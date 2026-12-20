package io.github.abiodundotdev.payments.domain;

import jakarta.persistence.*;
import java.time.Instant;

/** Providers retry webhooks; the unique (provider, event_id) pair makes each one count once. */
@Entity
@Table(name = "webhook_events", uniqueConstraints = @UniqueConstraint(columnNames = {"provider", "eventId"}))
public class WebhookEvent {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String provider;
    private String eventId;
    private String outcome;
    private Instant receivedAt;

    protected WebhookEvent() {}

    public WebhookEvent(String provider, String eventId, String outcome, Instant receivedAt) {
        this.provider = provider;
        this.eventId = eventId;
        this.outcome = outcome;
        this.receivedAt = receivedAt;
    }
}
