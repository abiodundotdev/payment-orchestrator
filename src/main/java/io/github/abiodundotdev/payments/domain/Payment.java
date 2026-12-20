package io.github.abiodundotdev.payments.domain;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payments")
public class Payment {
    @Id
    private UUID id;
    private String idempotencyKey;
    private String requestHash;
    private String customerId;
    private String reference;
    @Column(precision = 19, scale = 2)
    private BigDecimal amount;
    private String currency;
    @Enumerated(EnumType.STRING)
    private PaymentStatus status;
    private String provider;
    private String providerReference;
    private String failureReason;
    private Instant createdAt;
    private Instant updatedAt;
    @Version
    private long version;

    protected Payment() {}

    public Payment(String idempotencyKey, String requestHash, String customerId, String reference, BigDecimal amount, String currency, Instant now) {
        if (amount == null || amount.signum() <= 0 || amount.scale() > 2) throw new IllegalArgumentException("Amount must be positive with at most 2 decimals.");
        this.id = UUID.randomUUID();
        this.idempotencyKey = idempotencyKey;
        this.requestHash = requestHash;
        this.customerId = customerId;
        this.reference = reference;
        this.amount = amount;
        this.currency = currency;
        this.status = PaymentStatus.CREATED;
        this.createdAt = now;
        this.updatedAt = now;
    }

    /** Applies a transition if the state machine allows it; returns false (and changes nothing) for stale or replayed updates. */
    public boolean moveTo(PaymentStatus next, String reason, Instant now) {
        if (!status.canMoveTo(next)) return false;
        status = next;
        if (next == PaymentStatus.FAILED) failureReason = reason;
        updatedAt = now;
        return true;
    }

    public void assignProvider(String provider, String providerReference, Instant now) {
        this.provider = provider;
        this.providerReference = providerReference;
        this.updatedAt = now;
    }

    public UUID getId() { return id; }
    public String getIdempotencyKey() { return idempotencyKey; }
    public String getRequestHash() { return requestHash; }
    public String getCustomerId() { return customerId; }
    public String getReference() { return reference; }
    public BigDecimal getAmount() { return amount; }
    public String getCurrency() { return currency; }
    public PaymentStatus getStatus() { return status; }
    public String getProvider() { return provider; }
    public String getProviderReference() { return providerReference; }
    public String getFailureReason() { return failureReason; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
