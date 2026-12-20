package io.github.abiodundotdev.payments.psp;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import org.springframework.stereotype.Component;

/**
 * Tries providers in priority order, each behind its own circuit breaker.
 *
 * Failover rules are about never charging a customer twice:
 * - not delivered (connection refused, circuit open): try the next provider;
 * - declined: final, do not try elsewhere (a decline is the bank's answer, not an outage);
 * - outcome unknown (timeout after sending): stop, keep the payment PROCESSING with that provider, and let
 *   reconciliation ask the provider what happened.
 */
@Component
public class PaymentRouter {
    public record Attempt(String provider, String outcome, String detail) {}

    public record Routed(Optional<String> provider, Optional<PspClient.ChargeResult> result, boolean outcomeUnknown, List<Attempt> attempts) {}

    private final List<PspClient> ordered;
    private final CircuitBreakerRegistry breakers;
    private final MeterRegistry metrics;

    public PaymentRouter(List<PspClient> clients, PspProperties props, CircuitBreakerRegistry breakers, MeterRegistry metrics) {
        this.ordered = clients.stream().sorted(Comparator.comparingInt(c -> props.providers().stream()
                .filter(p -> p.name().equals(c.name())).mapToInt(PspProperties.Provider::priority).findFirst().orElse(100))).toList();
        this.breakers = breakers;
        this.metrics = metrics;
    }

    public Routed charge(PspClient.ChargeRequest request) {
        var attempts = new ArrayList<Attempt>();
        for (var client : ordered) {
            var breaker = breakers.circuitBreaker(client.name(), "psp");
            try {
                var result = breaker.executeSupplier(() -> client.charge(request));
                attempts.add(new Attempt(client.name(), result.outcome().name(), result.reason()));
                count(client.name(), result.outcome().name());
                return new Routed(Optional.of(client.name()), Optional.of(result), false, attempts);
            } catch (CallNotPermittedException | PspClient.NotDeliveredException e) {
                var outcome = e instanceof CallNotPermittedException ? "CIRCUIT_OPEN" : "NOT_DELIVERED";
                attempts.add(new Attempt(client.name(), outcome, e.getMessage()));
                count(client.name(), outcome);
            } catch (PspClient.OutcomeUnknownException e) {
                attempts.add(new Attempt(client.name(), "UNKNOWN", e.getMessage()));
                count(client.name(), "UNKNOWN");
                return new Routed(Optional.of(client.name()), Optional.empty(), true, attempts);
            }
        }
        return new Routed(Optional.empty(), Optional.empty(), false, attempts);
    }

    public PspClient client(String name) {
        return ordered.stream().filter(c -> c.name().equals(name)).findFirst().orElseThrow();
    }

    private void count(String provider, String outcome) {
        metrics.counter("payments.provider_calls", "provider", provider, "outcome", outcome).increment();
    }
}
