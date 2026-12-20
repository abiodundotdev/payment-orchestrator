package io.github.abiodundotdev.payments.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.abiodundotdev.payments.domain.PaymentStatus;
import io.github.abiodundotdev.payments.service.PaymentService;
import java.math.BigDecimal;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Payment requests from other services (loan repayments, BNPL instalments, disbursement fees). The request id is
 * the idempotency key, so a redelivered message returns the existing payment and never charges twice.
 */
@Component
public class PaymentRequestsConsumer {
    public record PaymentRequested(String requestId, String customerId, String reference, BigDecimal amount, String currency) {}

    private final ObjectMapper json;
    private final PaymentService service;

    public PaymentRequestsConsumer(ObjectMapper json, PaymentService service) {
        this.json = json;
        this.service = service;
    }

    @KafkaListener(topics = "${payments.requests-topic:payment.requested}", concurrency = "3")
    public PaymentStatus onMessage(String payload) throws JsonProcessingException {
        var m = json.readValue(payload, PaymentRequested.class);
        if (m.requestId() == null || m.customerId() == null || m.amount() == null || m.currency() == null) throw new InvalidRequestException(payload);
        return service.create(new PaymentService.NewPayment(m.customerId(), m.reference(), m.amount(), m.currency()), "kafka:" + m.requestId()).getStatus();
    }

    public static class InvalidRequestException extends RuntimeException {
        public InvalidRequestException(String payload) { super("Payment request is missing required fields: " + payload); }
    }
}
