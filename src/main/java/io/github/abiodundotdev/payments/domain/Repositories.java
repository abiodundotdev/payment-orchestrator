package io.github.abiodundotdev.payments.domain;

import jakarta.persistence.LockModeType;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

public interface Repositories {
    interface Payments extends JpaRepository<Payment, UUID> {
        Optional<Payment> findByIdempotencyKey(String key);

        /** Row lock: webhooks, reconciliation and the original request never update one payment at the same time. */
        @Lock(LockModeType.PESSIMISTIC_WRITE)
        @Query("select p from Payment p where p.id = :id")
        Optional<Payment> lockById(UUID id);

        @Query("select p.id from Payment p where p.provider = :provider and p.providerReference = :ref")
        Optional<UUID> findIdByProviderReference(String provider, String ref);

        @Query("select p.id from Payment p where p.status = io.github.abiodundotdev.payments.domain.PaymentStatus.PROCESSING and p.updatedAt < :before order by p.updatedAt")
        List<UUID> findStuck(Instant before, Limit limit);
    }

    interface Attempts extends JpaRepository<PaymentAttempt, Long> {
        List<PaymentAttempt> findByPaymentIdOrderById(UUID paymentId);
    }

    interface Webhooks extends JpaRepository<WebhookEvent, Long> {}
}
