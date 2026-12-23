package com.modelgate.access;

import org.springframework.beans.factory.annotation.Value;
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
import java.security.MessageDigest;

/**
 * Guards {@code /admin/api/**} with a shared token.
 *
 * <p>Deliberately minimal: one token, compared as a header. There is no user table, no session and no role
 * model — the console is an operator tool on a loopback-bound gateway, and the real access control story is the
 * data plane's. An empty configured token disables the check entirely, which is the dev default and is logged
 * loudly once at startup by the gateway banner.
 *
 * <p>Only the API is guarded, not the console's static files. The SPA has to load before a token can be typed
 * into it, so {@code /admin/index.html} is public; the token lives in the page's sessionStorage and is sent on
 * every {@code /admin/api} call.
 *
 * <p>The guard decides with the same {@link PathPattern} matcher that routes the request to a controller, not
 * with a prefix test on the raw path. A prefix test is not equivalent: Spring ignores matrix parameters, so
 * {@code /admin;x/api/overview} reaches the overview handler while a raw {@code startsWith("/admin/api")} would
 * have judged it unguarded and let it through. The filter and the router must agree on what "/admin/api" means,
 * and sharing the matcher is the only way to guarantee that.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class AdminTokenFilter implements WebFilter {

    public static final String HEADER = "X-Admin-Token";

    /** Matches exactly what the admin controllers are mapped under, including matrix-parameter paths. */
    private static final PathPattern ADMIN_API = new PathPatternParser().parse("/admin/api/**");

    private final String configuredToken;
    private final byte[] configuredTokenBytes;

    public AdminTokenFilter(@Value("${gateway.admin.token:}") String configuredToken) {
        this.configuredToken = configuredToken == null ? "" : configuredToken.trim();
        this.configuredTokenBytes = this.configuredToken.getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        if (!ADMIN_API.matches(exchange.getRequest().getPath()) || configuredToken.isBlank()) {
            return chain.filter(exchange);
        }

        String supplied = exchange.getRequest().getHeaders().getFirst(HEADER);
        if (supplied != null && MessageDigest.isEqual(configuredTokenBytes,
                supplied.getBytes(StandardCharsets.UTF_8))) {
            return chain.filter(exchange);
        }

        exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] body = ("{\"error\":{\"message\":\"admin token required\","
                + "\"type\":\"invalid_request_error\",\"code\":\"unauthorized\"}}")
                .getBytes(StandardCharsets.UTF_8);
        return exchange.getResponse().writeWith(
                Mono.just(exchange.getResponse().bufferFactory().wrap(body)));
    }
}
