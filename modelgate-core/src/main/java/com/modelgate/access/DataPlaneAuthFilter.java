package com.modelgate.access;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

/**
 * Authenticates data-plane callers when {@code gateway.auth.enabled} is on.
 *
 * <p>Only {@code /v1/**} is guarded. The console, the actuator and the admin API have their own gate
 * ({@link AdminTokenFilter}), and the static bundle has to load before anyone can type a token.
 *
 * <p>The identity is computed with {@link ApiKeyIdentity} — the same 16-hex truncation the limiter counts
 * against — so a key registered through the console is immediately the same thing the limiter and the gate
 * see. The raw secret is never compared or stored.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 15)
public class DataPlaneAuthFilter implements WebFilter {

    /** The data plane: the two OpenAI-compatible endpoints. */
    private static final PathPattern V1 = new PathPatternParser().parse("/v1/**");

    private final ApiKeyGate gate;

    public DataPlaneAuthFilter(ApiKeyGate gate) {
        this.gate = gate;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (!gate.enabled() || !V1.matches(exchange.getRequest().getPath())) {
            return chain.filter(exchange);
        }

        String identity = ApiKeyIdentity.of(
                exchange.getRequest().getHeaders().getFirst("X-Api-Key"));
        if (gate.allows(identity)) {
            return chain.filter(exchange);
        }

        exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] body = ("{\"error\":{\"message\":\"a valid X-Api-Key is required for this gateway\","
                + "\"type\":\"invalid_request_error\",\"code\":\"invalid_api_key\"}}")
                .getBytes(StandardCharsets.UTF_8);
        return exchange.getResponse().writeWith(
                Mono.just(exchange.getResponse().bufferFactory().wrap(body)));
    }
}
