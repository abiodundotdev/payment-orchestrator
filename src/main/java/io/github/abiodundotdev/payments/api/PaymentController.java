package io.github.abiodundotdev.payments.api;

import io.github.abiodundotdev.payments.domain.Payment;
import io.github.abiodundotdev.payments.domain.PaymentStatus;
import io.github.abiodundotdev.payments.domain.Repositories;
import io.github.abiodundotdev.payments.service.PaymentService;
import io.github.abiodundotdev.payments.service.WebhookService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import java.math.BigDecimal;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class PaymentController {
    public record CreatePayment(@NotBlank String customerId, @NotBlank String reference, @NotNull @Positive @Digits(integer = 17, fraction = 2) BigDecimal amount,
                                @NotBlank @Size(min = 3, max = 3) String currency) {}
    public record AttemptView(String provider, String outcome) {}
    public record PaymentView(UUID id, String customerId, String reference, BigDecimal amount, String currency, PaymentStatus status,
                              String provider, String providerReference, String failureReason, Instant createdAt, List<AttemptView> attempts) {}

    private final PaymentService payments;
    private final WebhookService webhooks;
    private final Repositories.Attempts attempts;

    public PaymentController(PaymentService payments, WebhookService webhooks, Repositories.Attempts attempts) {
        this.payments = payments;
        this.webhooks = webhooks;
        this.attempts = attempts;
    }

    @PostMapping("/payments")
    public ResponseEntity<PaymentView> create(@RequestHeader("Idempotency-Key") @NotBlank String key, @Valid @RequestBody CreatePayment r) {
        var p = payments.create(new PaymentService.NewPayment(r.customerId(), r.reference(), r.amount(), r.currency().toUpperCase()), key);
        var status = p.getStatus() == PaymentStatus.PROCESSING ? HttpStatus.ACCEPTED : HttpStatus.CREATED;
        return ResponseEntity.status(status).location(URI.create("/payments/" + p.getId())).body(view(p));
    }

    @GetMapping("/payments/{id}")
    public PaymentView get(@PathVariable UUID id) { return view(payments.get(id)); }

    @PostMapping("/webhooks/{provider}")
    public ResponseEntity<String> webhook(@PathVariable String provider, @RequestHeader(value = "X-Signature", required = false) String signature,
                                          @RequestBody String body) throws Exception {
        return ResponseEntity.ok(webhooks.handle(provider, body, signature).name());
    }

    private PaymentView view(Payment p) {
        var a = attempts.findByPaymentIdOrderById(p.getId()).stream().map(x -> new AttemptView(x.getProvider(), x.getOutcome())).toList();
        return new PaymentView(p.getId(), p.getCustomerId(), p.getReference(), p.getAmount(), p.getCurrency(), p.getStatus(), p.getProvider(),
                p.getProviderReference(), p.getFailureReason(), p.getCreatedAt(), a);
    }
}
