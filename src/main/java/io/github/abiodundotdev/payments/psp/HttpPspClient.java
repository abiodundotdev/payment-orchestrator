package io.github.abiodundotdev.payments.psp;

import java.net.ConnectException;
import java.net.UnknownHostException;
import java.net.http.HttpConnectTimeoutException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/**
 * REST provider: POST {baseUrl}/charges with an Idempotency-Key header, GET {baseUrl}/charges/by-key/{key}.
 * Transport errors are split by whether the request could have reached the provider (see PspClient).
 */
public class HttpPspClient implements PspClient {
    record ChargeBody(String customerId, java.math.BigDecimal amount, String currency, String reference) {}
    record ProviderResponse(String id, String status, String reason) {}

    private final PspProperties.Provider config;
    private final RestClient http;

    public HttpPspClient(PspProperties.Provider config, RestClient.Builder builder) {
        this.config = config;
        this.http = builder.baseUrl(config.baseUrl()).defaultHeader("Authorization", "Bearer " + config.apiKey()).build();
    }

    @Override
    public String name() { return config.name(); }

    @Override
    public ChargeResult charge(ChargeRequest r) {
        return call(() -> http.post().uri("/charges").header("Idempotency-Key", r.paymentId().toString())
                .body(new ChargeBody(r.customerId(), r.amount(), r.currency(), r.reference())).retrieve().body(ProviderResponse.class));
    }

    @Override
    public ChargeResult status(java.util.UUID paymentId) {
        return call(() -> http.get().uri("/charges/by-key/{key}", paymentId).retrieve().body(ProviderResponse.class));
    }

    private ChargeResult call(java.util.function.Supplier<ProviderResponse> request) {
        try {
            var res = request.get();
            var outcome = switch (res.status().toLowerCase()) {
                case "succeeded", "success", "paid" -> ChargeResult.Outcome.SUCCEEDED;
                case "declined", "failed" -> ChargeResult.Outcome.DECLINED;
                default -> ChargeResult.Outcome.PENDING;
            };
            return new ChargeResult(outcome, res.id(), res.reason());
        } catch (ResourceAccessException e) {
            var cause = e.getMostSpecificCause();
            if (cause instanceof ConnectException || cause instanceof UnknownHostException || cause instanceof HttpConnectTimeoutException)
                throw new NotDeliveredException(name() + " unreachable", e);
            throw new OutcomeUnknownException(name() + " did not answer", e);
        }
    }
}
