package io.github.abiodundotdev.payments.psp;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("psp")
public record PspProperties(List<Provider> providers, Duration timeout) {
    /** priority: lower is tried first. webhookSecret: shared secret for HMAC-SHA256 webhook signatures. */
    public record Provider(String name, String baseUrl, int priority, String webhookSecret, String apiKey) {}

    public PspProperties {
        if (providers == null) providers = List.of();
        if (timeout == null) timeout = Duration.ofSeconds(5);
    }

    public Provider provider(String name) {
        return providers.stream().filter(p -> p.name().equals(name)).findFirst().orElseThrow(() -> new IllegalArgumentException("Unknown provider " + name));
    }
}
