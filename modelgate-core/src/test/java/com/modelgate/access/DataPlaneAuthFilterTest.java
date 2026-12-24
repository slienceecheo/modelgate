package com.modelgate.access;

import com.modelgate.control.admin.ApiKeyRepository;
import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The data-plane gate only looks at {@code /v1/**}, and only when the switch is on.
 */
class DataPlaneAuthFilterTest {

    private static final WebFilterChain PASS_THROUGH = exchange -> Mono.empty();

    private static ApiKeyGate gateOn(String... enabledRawKeys) {
        List<ApiKeyRepository.ApiKeyRow> rows = new java.util.ArrayList<>();
        long id = 1;
        for (String raw : enabledRawKeys) {
            rows.add(new ApiKeyRepository.ApiKeyRow(id++, ApiKeyIdentity.of(raw), "k", true));
        }
        ApiKeyGate gate = new ApiKeyGate(new ApiKeyRepository(null) {
            @Override
            public List<ApiKeyRow> list() {
                return rows;
            }
        }, true);
        gate.refresh();
        return gate;
    }

    private static MockServerWebExchange exchange(String path, String apiKey) {
        MockServerHttpRequest.BaseBuilder<?> builder = MockServerHttpRequest.post(path);
        if (apiKey != null) {
            builder.header("X-Api-Key", apiKey);
        }
        return MockServerWebExchange.from(builder.build());
    }

    @Test
    void withTheGateOffTheFilterNeverBlocks() {
        DataPlaneAuthFilter filter = new DataPlaneAuthFilter(new ApiKeyGate(null, false));
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/v1/chat/completions", null), ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertTrue(called.get());
    }

    @Test
    void withTheGateOnAnUnknownKeyIsRejectedWith401() {
        DataPlaneAuthFilter filter = new DataPlaneAuthFilter(gateOn("sk-good-1"));
        AtomicBoolean called = new AtomicBoolean();
        MockServerWebExchange exchange = exchange("/v1/chat/completions", "sk-bad-1");

        filter.filter(exchange, ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertFalse(called.get(), "the chain must not run for an unknown key");
        org.junit.jupiter.api.Assertions.assertEquals(
                401, exchange.getResponse().getStatusCode().value());
    }

    @Test
    void withTheGateOnAMissingKeyIsRejected() {
        DataPlaneAuthFilter filter = new DataPlaneAuthFilter(gateOn("sk-good-1"));
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/v1/chat/completions", null), ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertFalse(called.get());
    }

    @Test
    void withTheGateOnARegisteredKeyPasses() {
        DataPlaneAuthFilter filter = new DataPlaneAuthFilter(gateOn("sk-good-1"));
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/v1/chat/completions", "sk-good-1"), ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertTrue(called.get());
    }

    /** The console and the admin API have their own gate; this filter must not touch them. */
    @Test
    void theAdminApiAndConsoleAreNotGuardedByThisFilter() {
        DataPlaneAuthFilter filter = new DataPlaneAuthFilter(gateOn("sk-good-1"));
        AtomicBoolean called = new AtomicBoolean();

        filter.filter(exchange("/admin/api/overview", null), ex -> {
            called.set(true);
            return Mono.empty();
        }).block();

        assertTrue(called.get(), "an admin path must not be refused by the data-plane gate");
    }
}
