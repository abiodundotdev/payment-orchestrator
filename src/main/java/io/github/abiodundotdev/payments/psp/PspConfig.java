package io.github.abiodundotdev.payments.psp;

import java.net.http.HttpClient;
import java.util.List;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
public class PspConfig {
    @Bean
    List<PspClient> pspClients(PspProperties props, RestClient.Builder builder) {
        return props.providers().stream().<PspClient>map(p -> {
            var factory = new JdkClientHttpRequestFactory(HttpClient.newBuilder().connectTimeout(props.timeout()).build());
            factory.setReadTimeout(props.timeout());
            return new HttpPspClient(p, builder.clone().requestFactory(factory));
        }).toList();
    }
}
