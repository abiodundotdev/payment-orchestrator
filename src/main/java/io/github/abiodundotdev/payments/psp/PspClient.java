package io.github.abiodundotdev.payments.psp;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * A payment service provider. Our payment id is sent as the provider's idempotency key, so retrying a charge with
 * the same provider can never charge the customer twice.
 */
public interface PspClient {
    String name();

    ChargeResult charge(ChargeRequest request);

    /** Looks a charge up by our payment id (the idempotency key), which works even when the charge call timed out. */
    ChargeResult status(UUID paymentId);

    record ChargeRequest(UUID paymentId, String customerId, BigDecimal amount, String currency, String reference) {}

    record ChargeResult(Outcome outcome, String providerReference, String reason) {
        public enum Outcome { SUCCEEDED, PENDING, DECLINED }
    }

    /** The provider never received the request (connection refused, DNS, circuit open): safe to try another provider. */
    class NotDeliveredException extends RuntimeException {
        public NotDeliveredException(String m, Throwable cause) { super(m, cause); }
    }

    /** The request may have reached the provider but no answer came back: NOT safe to try another provider. */
    class OutcomeUnknownException extends RuntimeException {
        public OutcomeUnknownException(String m, Throwable cause) { super(m, cause); }
    }
}
