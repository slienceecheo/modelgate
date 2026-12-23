package com.modelgate.access;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.net.URI;

/**
 * Sends {@code /admin} and {@code /admin/} to the console's entry page.
 *
 * <p>Spring Boot serves {@code static/admin/index.html} at {@code /admin/index.html} but not at the directory
 * itself — there is no welcome-file rule for a subdirectory. This filter fills that gap with a redirect so an
 * operator who types {@code /admin} lands on the console instead of a 404.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 20)
public class ConsoleRedirect implements WebFilter {

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        String path = exchange.getRequest().getPath().value();
        if ("/admin".equals(path) || "/admin/".equals(path)) {
            exchange.getResponse().setStatusCode(HttpStatus.FOUND);
            exchange.getResponse().getHeaders().setLocation(URI.create("/admin/index.html"));
            return Mono.empty();
        }
        return chain.filter(exchange);
    }
}
