package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The plan's failure-classification table, exercised end to end.
 *
 * <p>The point of these tests is that a failure is not written to {@code call_record} as a success: a failing
 * row carries a non-2xx status and an error code. The metrics side of the same table is covered by
 * {@code MetricsRecorderTest} (unit) and {@code ObservabilityEndToEndTest} (success path); what was missing
 * here is the row itself.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FailureClassificationEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    com.modelgate.observe.CallRecordRepository calls;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:failclass;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("gateway.bootstrap.services[0].name", () -> "broken");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "broken-1");
        registry.add("gateway.bootstrap.instances[0].service", () -> "broken");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:1");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "dead-model");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "dead");
        registry.add("gateway.bootstrap.routes[0].service", () -> "broken");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    private void awaitFlush() {
        try {
            Thread.sleep(900);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void anUpstreamFailureReachesTheCallerAsA502() {
        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"dead\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isEqualTo(502);
    }

    @Test
    void theFailureRowCarriesANon200StatusAndAnErrorCode() {
        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"dead\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isEqualTo(502);

        awaitFlush();
        com.modelgate.observe.CallRecord row = calls.page(0, 1).stream().findFirst().orElse(null);

        assertNotNull(row, "the failed call should have been written to call_record");
        assertNotEquals(200, row.status(), "a failed call must not be recorded as 200");
        assertEquals(502, row.status());
        assertNotNull(row.errorCode(), "a failure row must carry an error code");
        assertTrue(row.errorCode().contains("upstream"),
                "expected an upstream classification, got " + row.errorCode());
        assertEquals("dead-model", row.model(), "the row records the upstream model, not the alias");
    }
}
