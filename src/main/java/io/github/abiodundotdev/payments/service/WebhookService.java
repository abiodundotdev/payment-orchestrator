package io.github.abiodundotdev.payments.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.abiodundotdev.payments.domain.Repositories;
import io.github.abiodundotdev.payments.domain.WebhookEvent;
import io.github.abiodundotdev.payments.psp.PspClient;
import io.github.abiodundotdev.payments.psp.PspProperties;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.HexFormat;
import java.util.UUID;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

/**
 * Provider webhooks: verify the HMAC-SHA256 signature over the raw body (constant-time comparison), record the event
 * id once, then apply the status through the same locked state machine as everything else.
 */
@Service
public class WebhookService {
    public record Notification(String eventId, UUID paymentId, String providerReference, String status, String reason) {}
    public enum Result { APPLIED, IGNORED_STALE, DUPLICATE }

    private final PspProperties props;
    private final Repositories.Webhooks webhooks;
    private final PaymentService payments;
    private final ObjectMapper json;
    private final Clock clock;
    private final MeterRegistry metrics;

    public WebhookService(PspProperties props, Repositories.Webhooks webhooks, PaymentService payments, ObjectMapper json, Clock clock, MeterRegistry metrics) {
        this.props = props;
        this.webhooks = webhooks;
        this.payments = payments;
        this.json = json;
        this.clock = clock;
        this.metrics = metrics;
    }

    public Result handle(String provider, String rawBody, String signature) throws Exception {
        var secret = props.provider(provider).webhookSecret();
        if (signature == null || !MessageDigest.isEqual(sign(secret, rawBody).getBytes(StandardCharsets.UTF_8), signature.getBytes(StandardCharsets.UTF_8))) {
            metrics.counter("payments.webhooks", "provider", provider, "result", "bad_signature").increment();
            throw new InvalidSignatureException();
        }
        var n = json.readValue(rawBody, Notification.class);
        try {
            webhooks.saveAndFlush(new WebhookEvent(provider, n.eventId(), n.status(), clock.instant()));
        } catch (DataIntegrityViolationException duplicate) {
            metrics.counter("payments.webhooks", "provider", provider, "result", "duplicate").increment();
            return Result.DUPLICATE;
        }
        var outcome = switch (n.status().toUpperCase()) {
            case "SUCCEEDED" -> PspClient.ChargeResult.Outcome.SUCCEEDED;
            case "FAILED", "DECLINED" -> PspClient.ChargeResult.Outcome.DECLINED;
            default -> PspClient.ChargeResult.Outcome.PENDING;
        };
        var changed = payments.applyLocked(n.paymentId(), new PspClient.ChargeResult(outcome, n.providerReference(), n.reason()));
        var result = changed ? Result.APPLIED : Result.IGNORED_STALE;
        metrics.counter("payments.webhooks", "provider", provider, "result", result.name().toLowerCase()).increment();
        return result;
    }

    public static String sign(String secret, String body) throws Exception {
        var mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return HexFormat.of().formatHex(mac.doFinal(body.getBytes(StandardCharsets.UTF_8)));
    }

    public static class InvalidSignatureException extends RuntimeException {
        public InvalidSignatureException() { super("Webhook signature is missing or invalid."); }
    }
}
