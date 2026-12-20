package io.github.abiodundotdev.payments;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import io.github.abiodundotdev.payments.domain.PaymentStatus;
import io.github.abiodundotdev.payments.kafka.PaymentRequestsConsumer;
import io.github.abiodundotdev.payments.outbox.OutboxRepository;
import io.github.abiodundotdev.payments.psp.PspClient;
import io.github.abiodundotdev.payments.service.PaymentService;
import io.github.abiodundotdev.payments.service.Reconciler;
import io.github.abiodundotdev.payments.service.WebhookService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import(FakeProviders.class)
class PaymentFlowTest {
    @Autowired PaymentService service;
    @Autowired WebhookService webhooks;
    @Autowired Reconciler reconciler;
    @Autowired PaymentRequestsConsumer consumer;
    @Autowired OutboxRepository outbox;
    @Autowired CircuitBreakerRegistry breakers;
    @Autowired MockMvc mvc;
    @Autowired FakeProviders.Fake providerA;
    @Autowired FakeProviders.Fake providerB;
    @MockitoBean KafkaTemplate<String, String> kafka;

    @BeforeEach
    void reset() {
        providerA.reset();
        providerB.reset();
        breakers.getAllCircuitBreakers().forEach(CircuitBreaker::reset);
    }

    private static PaymentService.NewPayment pay(String ref) { return new PaymentService.NewPayment("cus-1", ref, new BigDecimal("2500.00"), "NGN"); }

    private long events(UUID paymentId, String type) {
        return outbox.findAll().stream().filter(e -> e.getAggregateId().equals(paymentId.toString()) && e.getType().equals(type)).count();
    }

    @Test
    void charges_the_first_provider_and_publishes_one_success_event() {
        var p = service.create(pay("inv-1"), UUID.randomUUID().toString());
        assertThat(p.getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(p.getProvider()).isEqualTo("provider-a");
        assertThat(events(p.getId(), "PaymentSucceeded")).isEqualTo(1);
    }

    @Test
    void fails_over_when_a_provider_is_unreachable_but_never_after_a_decline() {
        providerA.mode = FakeProviders.Mode.DOWN;
        var routed = service.create(pay("inv-2"), UUID.randomUUID().toString());
        assertThat(routed.getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(routed.getProvider()).isEqualTo("provider-b");

        providerA.mode = FakeProviders.Mode.DECLINE;
        var declined = service.create(pay("inv-3"), UUID.randomUUID().toString());
        assertThat(declined.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(declined.getFailureReason()).isEqualTo("insufficient_funds");
        assertThat(providerB.charged).doesNotContain(declined.getId());
    }

    @Test
    void a_provider_that_keeps_failing_is_skipped_by_its_circuit_breaker() {
        providerA.mode = FakeProviders.Mode.DOWN;
        for (int i = 0; i < 4; i++) service.create(pay("cb-" + i), UUID.randomUUID().toString());
        assertThat(breakers.circuitBreaker("provider-a").getState()).isEqualTo(CircuitBreaker.State.OPEN);
        var p = service.create(pay("cb-x"), UUID.randomUUID().toString());
        assertThat(p.getProvider()).isEqualTo("provider-b");
    }

    @Test
    void a_timeout_is_not_failed_over_and_reconciliation_settles_it() {
        providerA.mode = FakeProviders.Mode.TIMEOUT;
        var p = service.create(pay("inv-4"), UUID.randomUUID().toString());
        assertThat(p.getStatus()).isEqualTo(PaymentStatus.PROCESSING);
        assertThat(p.getProvider()).isEqualTo("provider-a");
        assertThat(providerB.charges.get()).isZero(); // no second charge elsewhere
        assertThat(reconciler.reconcile()).isGreaterThanOrEqualTo(1);
        assertThat(service.get(p.getId()).getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
    }

    @Test
    void all_providers_down_fails_the_payment() {
        providerA.mode = FakeProviders.Mode.DOWN;
        providerB.mode = FakeProviders.Mode.DOWN;
        var p = service.create(pay("inv-5"), UUID.randomUUID().toString());
        assertThat(p.getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(events(p.getId(), "PaymentFailed")).isEqualTo(1);
    }

    @Test
    void parallel_requests_with_one_idempotency_key_charge_once() throws Exception {
        providerA.delayMillis = 200;
        var key = UUID.randomUUID().toString();
        var pool = Executors.newFixedThreadPool(10);
        var start = new CountDownLatch(1);
        var futures = new ArrayList<Future<UUID>>();
        for (int i = 0; i < 10; i++) futures.add(pool.submit(() -> { start.await(); return service.create(pay("inv-6"), key).getId(); }));
        start.countDown();
        var ids = new java.util.HashSet<UUID>();
        for (var f : futures) ids.add(f.get(20, TimeUnit.SECONDS));
        pool.shutdown();
        assertThat(ids).hasSize(1);
        assertThat(providerA.charges.get()).isEqualTo(1);
        assertThatThrownBy(() -> service.create(new PaymentService.NewPayment("cus-1", "inv-6", new BigDecimal("9999.00"), "NGN"), key))
                .isInstanceOf(PaymentService.IdempotencyConflictException.class);
    }

    @Test
    void webhooks_are_verified_deduplicated_and_cannot_reopen_a_final_payment() throws Exception {
        providerA.mode = FakeProviders.Mode.PENDING;
        var p = service.create(pay("inv-7"), UUID.randomUUID().toString());
        assertThat(p.getStatus()).isEqualTo(PaymentStatus.PROCESSING);

        var ok = "{\"eventId\":\"evt-1\",\"paymentId\":\"%s\",\"status\":\"SUCCEEDED\"}".formatted(p.getId());
        var late = "{\"eventId\":\"evt-2\",\"paymentId\":\"%s\",\"status\":\"FAILED\",\"reason\":\"late\"}".formatted(p.getId());
        mvc.perform(post("/webhooks/provider-a").header("X-Signature", "bad").content(ok)).andExpect(status().isUnauthorized());
        assertThat(webhooks.handle("provider-a", ok, WebhookService.sign("secret-a", ok))).isEqualTo(WebhookService.Result.APPLIED);
        assertThat(webhooks.handle("provider-a", ok, WebhookService.sign("secret-a", ok))).isEqualTo(WebhookService.Result.DUPLICATE);
        assertThat(webhooks.handle("provider-a", late, WebhookService.sign("secret-a", late))).isEqualTo(WebhookService.Result.IGNORED_STALE);
        assertThat(service.get(p.getId()).getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(events(p.getId(), "PaymentSucceeded")).isEqualTo(1);
        assertThat(events(p.getId(), "PaymentFailed")).isZero();
    }

    @Test
    void webhook_and_reconciliation_racing_produce_exactly_one_final_event() throws Exception {
        providerA.mode = FakeProviders.Mode.PENDING;
        var p = service.create(pay("inv-8"), UUID.randomUUID().toString());
        var pool = Executors.newFixedThreadPool(8);
        var start = new CountDownLatch(1);
        var futures = new ArrayList<Future<?>>();
        for (int i = 0; i < 4; i++) {
            var body = "{\"eventId\":\"race-%d\",\"paymentId\":\"%s\",\"status\":\"SUCCEEDED\"}".formatted(i, p.getId());
            futures.add(pool.submit(() -> { start.await(); return webhooks.handle("provider-a", body, WebhookService.sign("secret-a", body)); }));
            futures.add(pool.submit(() -> { start.await(); return reconciler.reconcile(); }));
        }
        start.countDown();
        for (var f : futures) f.get(20, TimeUnit.SECONDS);
        pool.shutdown();
        assertThat(service.get(p.getId()).getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(events(p.getId(), "PaymentSucceeded")).isEqualTo(1);
    }

    @Test
    void api_and_kafka_requests() throws Exception {
        var body = "{\"customerId\":\"cus-9\",\"reference\":\"inv-9\",\"amount\":1500.00,\"currency\":\"ngn\"}";
        mvc.perform(post("/payments").header("Idempotency-Key", "api-9").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isCreated()).andExpect(jsonPath("$.status").value("SUCCEEDED")).andExpect(jsonPath("$.currency").value("NGN"));
        mvc.perform(post("/payments").header("Idempotency-Key", "api-9").contentType(MediaType.APPLICATION_JSON)
                .content(body.replace("1500.00", "1600.00"))).andExpect(status().isUnprocessableEntity());
        mvc.perform(post("/payments").header("Idempotency-Key", "api-10").contentType(MediaType.APPLICATION_JSON)
                .content(body.replace("1500.00", "-1"))).andExpect(status().isBadRequest());

        var msg = "{\"requestId\":\"r-1\",\"customerId\":\"cus-9\",\"reference\":\"loan-77-inst-3\",\"amount\":12000.00,\"currency\":\"NGN\"}";
        assertThat(consumer.onMessage(msg)).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(consumer.onMessage(msg)).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(providerA.charges.get()).isEqualTo(2); // one API payment + one Kafka payment, redelivery ignored
    }
}
