package com.modelgate.access;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.UUID;

/**
 * Gives every request a correlation id, and echoes a caller-supplied one back so a client can join its own
 * logs against the gateway's.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class RequestIdWebFilter implements WebFilter {

    public static final String HEADER = "X-Request-Id";
    public static final String ATTRIBUTE = "modelgate.requestId";
    public static final String START_NANOS_ATTRIBUTE = "modelgate.startNanos";

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String incoming = request.getHeaders().getFirst(HEADER);
        String requestId = incoming == null || incoming.isBlank() ? UUID.randomUUID().toString() : incoming;

        exchange.getAttributes().put(ATTRIBUTE, requestId);
        exchange.getAttributes().put(START_NANOS_ATTRIBUTE, System.nanoTime());
        exchange.getResponse().getHeaders().set(HEADER, requestId);
        return chain.filter(exchange);
    }
}
