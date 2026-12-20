# payment-orchestrator

A **payment orchestration microservice** in Java 21 and Spring Boot 3. It takes payment requests over REST or **Kafka**, routes each one to a payment service provider (PSP) in priority order behind circuit breakers, accepts signed provider webhooks, reconciles payments whose outcome was lost, and publishes exactly one final event per payment to Kafka.

The hard part of payments is not the happy path. The hard part is the failures in between: a provider that times out after taking the money, a webhook that arrives twice or after the payment is already settled, a client that retries a request. Every design choice below is about one rule: **never charge a customer twice, and never lose a payment.**

## Flow

```mermaid
sequenceDiagram
    participant C as Client / Kafka payment.requested
    participant O as payment-orchestrator
    participant DB as PostgreSQL
    participant A as provider-a
    participant B as provider-b
    participant K as Kafka payments.events

    C->>O: create (Idempotency-Key)
    O->>DB: insert payment CREATED (unique key)
    O->>A: charge (Idempotency-Key = payment id), no DB transaction open
    A--xO: connection refused
    O->>B: charge (failover is safe: A never received it)
    B-->>O: succeeded
    O->>DB: lock row, CREATED -> SUCCEEDED, outbox event (one transaction)
    O-->>K: PaymentSucceeded (outbox relay)
    B->>O: webhook (signed, retried)
    O->>DB: event id already seen -> ignored
```

## Payment states

`CREATED` -> `PROCESSING` -> `SUCCEEDED` or `FAILED`; `CREATED` can also go straight to a final state. `SUCCEEDED` and `FAILED` are final: no webhook, retry or reconciliation can move a payment out of them, so a late "failed" webhook after a success is recorded as stale and ignored (`payments.stale_updates`).

## Routing and failover

Providers are tried in `priority` order. Whether it is safe to try the next one depends on what happened:

| What happened | Meaning | Action |
|---|---|---|
| Connection refused, DNS failure, connect timeout | the provider never received the request | try the next provider |
| Circuit breaker open | the provider has been failing; do not call it | try the next provider |
| Declined | the bank's answer, not an outage | final `FAILED`, no failover |
| Read timeout after sending | the provider **may have charged** | stop; keep `PROCESSING` with that provider; reconciliation asks it later |
| Succeeded or pending | normal | apply |

Our payment id is sent as the provider's `Idempotency-Key`, so even a retry with the same provider cannot charge twice. Every attempt is stored in `payment_attempts` and returned by `GET /payments/{id}` for support.

Each provider has its own Resilience4j circuit breaker (opens at 50% failures over 20 calls, probes again after 30 s), with metrics per provider.

## Concurrency control

| Race | Protection |
|---|---|
| A client retries `POST /payments`, or sends it twice at once | Unique `idempotency_key`. The loser of the insert race reads the winner's payment instead of charging. The same key with a different body (amount, customer, reference, currency) is refused with `422`. |
| The API response, a webhook and the reconciliation job update one payment at once | **Mutual exclusion per payment:** every status change goes through one method that loads the row with `SELECT ... FOR UPDATE` and asks the state machine. Whoever reaches a final state first wins; the others become no-ops, so exactly one `PaymentSucceeded` or `PaymentFailed` is published. |
| A provider retries a webhook | Unique `(provider, event_id)` in `webhook_events`. |
| A slow provider holds database connections | The provider is called with **no transaction open**: the payment is saved first, the call is made, and the result is applied in a new short transaction. |
| Several replicas run reconciliation | Safe for the same reason: every update takes the row lock and checks the state machine. |

`PaymentFlowTest` proves these: 10 parallel requests with one key create one payment and one charge; 4 webhooks and 4 reconciliation runs racing on one payment produce exactly one success event.

## Webhooks

`POST /webhooks/{provider}` with header `X-Signature`: hex HMAC-SHA256 of the raw body with that provider's secret. Signatures are compared in constant time (`MessageDigest.isEqual`). Invalid or missing signatures get `401`. Body:

```json
{ "eventId": "evt_123", "paymentId": "8f7c...", "providerReference": "a-xyz", "status": "SUCCEEDED", "reason": null }
```

The response says what happened: `APPLIED`, `DUPLICATE` or `IGNORED_STALE`.

## Reconciliation

Every minute, payments in `PROCESSING` for more than 2 minutes (a lost webhook, or a charge that timed out) are looked up at their provider **by payment id** and settled through the same locked state machine. Looking up by our id rather than the provider's reference means a charge that timed out before the provider answered can still be found.

## Kafka

| Topic | Direction | Key | Events |
|---|---|---|---|
| `payment.requested` | consumed | request id | `PaymentRequested` from other services (loan repayments, instalments, fees) |
| `payments.events` | produced (outbox) | payment id | `PaymentSucceeded`, `PaymentFailed` |
| `payment.requested.DLT` | produced on failure | request id | unreadable or invalid requests, idempotency conflicts |

The Kafka request id becomes the idempotency key, so a redelivered request returns the existing payment. Final events are written to an outbox table in the same transaction as the status change and published in order by a relay (`acks=all`, idempotent producer, `event-id` header for consumer de-duplication).

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/payments` | Create a payment (header `Idempotency-Key` required). `201` when final, `202` while processing |
| `GET` | `/payments/{id}` | Status, provider, failure reason and every provider attempt |
| `POST` | `/webhooks/{provider}` | Signed provider notifications |

```bash
curl -X POST localhost:8080/payments -H 'Content-Type: application/json' -H 'Idempotency-Key: order-1001' \
  -d '{"customerId":"cus-1","reference":"order-1001","amount":2500.00,"currency":"NGN"}'
```

Compose starts WireMock stand-ins for both providers (`deploy/stubs`), so this works end to end without provider credentials.

## Observability

| Signal | How |
|---|---|
| Traces | OpenTelemetry, exported over OTLP to the collector and on to Jaeger. Micrometer Tracing bridges Spring to OpenTelemetry, and Spring Kafka observation puts the trace context in Kafka headers, so one trace follows a request from HTTP through the outbox to the consumer. |
| Metrics | Micrometer: HTTP latency histograms, JVM, connection pool, Kafka client and the business counters listed above, scraped by Prometheus at `/actuator/prometheus`. |
| Logs | Structured JSON (Elastic Common Schema) with `traceId` and `spanId` on every line. |
| Health | Actuator liveness and readiness groups, used by the Kubernetes probes. |

## Production readiness

- **Graceful shutdown:** in-flight requests and messages finish before the process stops; consumers commit and leave the group cleanly.
- **Containers:** multi-stage Dockerfile, non-root user, read-only root filesystem, all Linux capabilities dropped.
- **Kubernetes:** Deployment with liveness and readiness probes, resource requests and limits, a PodDisruptionBudget, and a HorizontalPodAutoscaler (`deploy/k8s`).
- **Configuration:** everything environment-specific comes from environment variables or a Secret; nothing sensitive is committed.
- **Database migrations:** Flyway, versioned SQL in `src/main/resources/db/migration`; Hibernate only validates.
- **CI:** build and test on every push and pull request, Docker image build, CodeQL code scanning, and Dependabot for dependency, Action and base-image updates.
- **Repository hygiene:** `SECURITY.md`, `CHANGELOG.md`, `Makefile`, `.editorconfig`, `.dockerignore`, MIT licence.

## Run it

```bash
make up        # or: docker compose up --build
```

| Service | Address |
|---|---|
| This service | http://localhost:8080 (OpenAPI UI at `/swagger-ui.html`) |
| Kafka (from the host) | localhost:9094 |
| Kafka UI | http://localhost:8090 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Compose also starts PostgreSQL where the service needs it, creates the Kafka topics with 6 partitions each, and runs an OpenTelemetry collector.

```bash
./gradlew build   # compile and run all tests
```

## Tests

`PaymentFlowTest` (Spring Boot test with fake providers whose behaviour, latency and charge counts are controlled; H2 in PostgreSQL mode with the real Flyway migration):

- success on the first provider with one event;
- failover when a provider is unreachable, and no failover after a decline;
- the circuit breaker skipping a provider that keeps failing;
- a timeout kept on its provider (no second charge elsewhere) and settled by reconciliation;
- all providers down giving a failed payment;
- 10 parallel requests with one idempotency key charging once, and a reused key with a different amount refused;
- webhook signature checks, duplicate events and a late "failed" webhook unable to reopen a successful payment;
- webhooks and reconciliation racing, producing exactly one final event;
- REST validation and Kafka requests with redelivery.

## Layout

```
src/main/java/.../domain    Payment, state machine, attempts, webhook events
src/main/java/.../psp       provider client, router with failover, configuration
src/main/java/.../service   PaymentService, WebhookService, Reconciler
src/main/java/.../kafka     request consumer and error handling
src/main/java/.../outbox    outbox entity, writer and Kafka relay
src/main/java/.../api       REST controller, problem details
deploy/                     Kubernetes, observability and provider stub config
```

## Licence

MIT
