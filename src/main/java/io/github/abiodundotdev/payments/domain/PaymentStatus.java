package io.github.abiodundotdev.payments.domain;

import java.util.Set;

/**
 * CREATED -> PROCESSING -> SUCCEEDED | FAILED, and CREATED -> FAILED when no provider accepts it. SUCCEEDED and
 * FAILED are final: a late or replayed webhook can never move a payment out of them.
 */
public enum PaymentStatus {
    CREATED, PROCESSING, SUCCEEDED, FAILED;

    public boolean canMoveTo(PaymentStatus next) {
        return switch (this) {
            case CREATED -> Set.of(PROCESSING, SUCCEEDED, FAILED).contains(next);
            case PROCESSING -> Set.of(SUCCEEDED, FAILED).contains(next);
            case SUCCEEDED, FAILED -> false;
        };
    }

    public boolean isFinal() { return this == SUCCEEDED || this == FAILED; }
}
