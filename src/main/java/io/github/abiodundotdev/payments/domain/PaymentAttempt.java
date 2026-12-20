package io.github.abiodundotdev.payments.domain;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;

/** Every call to a provider, successful or not, for support and provider-performance reporting. */
@Entity
@Table(name = "payment_attempts")
public class PaymentAttempt {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private UUID paymentId;
    private String provider;
    private String outcome;
    private String detail;
    private Instant attemptedAt;

    protected PaymentAttempt() {}

    public PaymentAttempt(UUID paymentId, String provider, String outcome, String detail, Instant at) {
        this.paymentId = paymentId;
        this.provider = provider;
        this.outcome = outcome;
        this.detail = detail == null ? null : detail.substring(0, Math.min(detail.length(), 500));
        this.attemptedAt = at;
    }

    public String getProvider() { return provider; }
    public String getOutcome() { return outcome; }
}
