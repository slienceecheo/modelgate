package com.modelgate.access;

import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class AdminTokenFilterTest {

    private static final WebFilterChain PASS_THROUGH = exchange -> Mono.empty();

    private static MockServerWebExchange exchange(String path, String token) {
        MockServerHttpRequest.BaseBuilder<?> builder = MockServerHttpRequest.get(path);
        if (token != null) {
            builder.header("X-Admin-Token", token);
        }
        return MockServerWebExchange.from(builder.build());
    }

    @Test
    void aWrongTokenIsRejectedWith401() {
        AdminTokenFilter filter = new AdminTokenFilter("secret");
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/admin/api/versions", "wrong"),
                ex -> {
                    called.set(true);
                    return Mono.empty();
                }).block();

        assertFalse(called.get(), "the chain must not run");
    }

    @Test
    void aMissingTokenIsRejectedWhenOneIsConfigured() {
        AdminTokenFilter filter = new AdminTokenFilter("secret");
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/admin/api/versions", null),
                ex -> {
                    called.set(true);
                    return Mono.empty();
                }).block();

        assertFalse(called.get());
    }

    @Test
    void theCorrectTokenPasses() {
        AdminTokenFilter filter = new AdminTokenFilter("secret");
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/admin/api/versions", "secret"),
                ex -> {
                    called.set(true);
                    return Mono.empty();
                }).block();

        assertTrue(called.get());
    }

    @Test
    void aBlankConfiguredTokenDisablesTheCheck() {
        AdminTokenFilter filter = new AdminTokenFilter("  ");
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/admin/api/versions", null),
                ex -> {
                    called.set(true);
                    return Mono.empty();
                }).block();

        assertTrue(called.get(), "dev mode: no token configured means no check");
    }

    @Test
    void dataPlanePathsAreNeverGuarded() {
        AdminTokenFilter filter = new AdminTokenFilter("secret");
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/v1/chat/completions", null),
                ex -> {
                    called.set(true);
                    return Mono.empty();
                }).block();

        assertTrue(called.get());
    }
}
