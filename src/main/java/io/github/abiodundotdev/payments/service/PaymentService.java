package io.github.abiodundotdev.payments.service;

import io.github.abiodundotdev.payments.domain.*;
import io.github.abiodundotdev.payments.outbox.OutboxWriter;
import io.github.abiodundotdev.payments.psp.PaymentRouter;
import io.github.abiodundotdev.payments.psp.PspClient;
import io.micrometer.core.instrument.MeterRegistry;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.UUID;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Creates and completes payments. Two rules shape it:
 * 1. Never hold a database transaction open across a provider call (a slow provider would exhaust the pool). The
 *    payment is saved first, the provider is called with no transaction, and the result is applied in a new short
 *    transaction under a row lock.
 * 2. Every status change goes through {@link #applyLocked}, which locks the row and asks the state machine. The API
 *    request, provider webhooks and the reconciliation job can all race on one payment; whichever reaches a final
 *    status first wins and the others become no-ops, so exactly one event is published.
 */
@Service
public class PaymentService {
    public record NewPayment(String customerId, String reference, BigDecimal amount, String currency) {}

    private final Repositories.Payments payments;
    private final Repositories.Attempts attempts;
    private final PaymentRouter router;
    private final OutboxWriter outbox;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final MeterRegistry metrics;

    public PaymentService(Repositories.Payments payments, Repositories.Attempts attempts, PaymentRouter router, OutboxWriter outbox,
                          PlatformTransactionManager txManager, Clock clock, MeterRegistry metrics) {
        this.payments = payments;
        this.attempts = attempts;
        this.router = router;
        this.outbox = outbox;
        this.tx = new TransactionTemplate(txManager);
        this.clock = clock;
        this.metrics = metrics;
    }

    public Payment create(NewPayment r, String idempotencyKey) {
        var hash = hash(r);
        var existing = payments.findByIdempotencyKey(idempotencyKey);
        if (existing.isPresent()) return sameRequestOrThrow(existing.get(), hash);

        Payment payment;
        try {
            payment = tx.execute(s -> payments.saveAndFlush(new Payment(idempotencyKey, hash, r.customerId(), r.reference(), r.amount(), r.currency(), clock.instant())));
        } catch (DataIntegrityViolationException raced) {
            // Another request with the same key inserted first: return its payment instead of charging again.
            return sameRequestOrThrow(payments.findByIdempotencyKey(idempotencyKey).orElseThrow(), hash);
        }

        var routed = router.charge(new PspClient.ChargeRequest(payment.getId(), r.customerId(), r.amount(), r.currency(), r.reference()));
        var id = payment.getId();
        tx.executeWithoutResult(s -> {
            routed.attempts().forEach(a -> attempts.save(new PaymentAttempt(id, a.provider(), a.outcome(), a.detail(), clock.instant())));
            var p = payments.lockById(id).orElseThrow();
            if (routed.provider().isEmpty()) {
                transition(p, PaymentStatus.FAILED, "No payment provider available.");
            } else if (routed.outcomeUnknown()) {
                p.assignProvider(routed.provider().get(), null, clock.instant());
                transition(p, PaymentStatus.PROCESSING, null);
            } else {
                var result = routed.result().orElseThrow();
                p.assignProvider(routed.provider().get(), result.providerReference(), clock.instant());
                apply(p, result);
            }
        });
        return payments.findById(id).orElseThrow();
    }

    /** Applies a provider answer (webhook or reconciliation) under the row lock. Returns true if the status changed. */
    public boolean applyLocked(UUID paymentId, PspClient.ChargeResult result) {
        return Boolean.TRUE.equals(tx.execute(s -> {
            var p = payments.lockById(paymentId).orElseThrow(() -> new PaymentNotFoundException(paymentId));
            if (result.providerReference() != null && p.getProviderReference() == null)
                p.assignProvider(p.getProvider(), result.providerReference(), clock.instant());
            return apply(p, result);
        }));
    }

    private boolean apply(Payment p, PspClient.ChargeResult result) {
        return switch (result.outcome()) {
            case SUCCEEDED -> transition(p, PaymentStatus.SUCCEEDED, null);
            case DECLINED -> transition(p, PaymentStatus.FAILED, result.reason() == null ? "Declined" : result.reason());
            case PENDING -> transition(p, PaymentStatus.PROCESSING, null);
        };
    }

    private boolean transition(Payment p, PaymentStatus next, String reason) {
        var from = p.getStatus();
        if (!p.moveTo(next, reason, clock.instant())) {
            if (from != next) metrics.counter("payments.stale_updates", "from", from.name(), "to", next.name()).increment();
            return false;
        }
        metrics.counter("payments.transitions", "to", next.name()).increment();
        if (next.isFinal()) {
            var event = new HashMap<String, Object>();
            event.put("paymentId", p.getId());
            event.put("customerId", p.getCustomerId());
            event.put("reference", p.getReference());
            event.put("amount", p.getAmount());
            event.put("currency", p.getCurrency());
            event.put("provider", p.getProvider());
            event.put("status", next);
            event.put("failureReason", p.getFailureReason());
            outbox.write(p.getId().toString(), next == PaymentStatus.SUCCEEDED ? "PaymentSucceeded" : "PaymentFailed", event);
        }
        return true;
    }

    public Payment get(UUID id) { return payments.findById(id).orElseThrow(() -> new PaymentNotFoundException(id)); }

    private Payment sameRequestOrThrow(Payment existing, String hash) {
        if (!existing.getRequestHash().equals(hash)) throw new IdempotencyConflictException();
        metrics.counter("payments.idempotent_replays").increment();
        return existing;
    }

    private static String hash(NewPayment r) {
        try {
            var s = String.join("|", r.customerId(), r.reference(), r.amount().stripTrailingZeros().toPlainString(), r.currency());
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static class IdempotencyConflictException extends RuntimeException {
        public IdempotencyConflictException() { super("This Idempotency-Key was already used with a different request."); }
    }

    public static class PaymentNotFoundException extends RuntimeException {
        public PaymentNotFoundException(UUID id) { super("Payment " + id + " not found."); }
    }
}
