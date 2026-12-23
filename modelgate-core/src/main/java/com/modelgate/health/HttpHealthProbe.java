package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.time.Duration;

/**
 * Active health check: GET {@code baseUrl + healthPath} and treat 2xx as healthy.
 *
 * <p>A path-less instance yields an empty {@link Mono} — no verdict. It is not a rule that the probe can
 * enforce on its own (the scheduler already skips such instances), but returning a value would tempt a future
 * caller into treating it as a verdict and resurrecting an instance that passive observations marked down.
 */
@Component
public class HttpHealthProbe implements HealthProbe {

    private static final Duration TIMEOUT = Duration.ofSeconds(3);

    private final WebClient webClient;

    public HttpHealthProbe(WebClient webClient) {
        this.webClient = webClient;
    }

    @Override
    public Mono<Boolean> probe(ConfigSnapshot.InstanceDef instance) {
        String path = instance.healthPath();
        if (path == null || path.isBlank()) {
            return Mono.empty();
        }

        return webClient.get()
                .uri(join(instance.baseUrl(), path))
                .exchangeToMono(response -> Mono.just(response.statusCode().is2xxSuccessful()))
                .timeout(TIMEOUT)
                .onErrorReturn(false);
    }

    private static String join(String baseUrl, String path) {
        String base = baseUrl == null ? "" : baseUrl;
        if (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return base + (path.startsWith("/") ? path : "/" + path);
    }
}
