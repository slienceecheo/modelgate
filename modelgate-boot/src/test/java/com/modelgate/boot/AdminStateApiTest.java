package com.modelgate.boot;

import com.fasterxml.jackson.databind.JsonNode;
import com.modelgate.control.ConfigService;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AdminStateApiTest {

    @LocalServerPort
    int port;

    @Autowired
    ConfigService configService;

    @Autowired
    SnapshotHolder holder;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:adminstate;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "i-1");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:1");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "m");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
        registry.add("gateway.bootstrap.rate-limits[0].scope", () -> "instance");
        registry.add("gateway.bootstrap.rate-limits[0].target", () -> "i-1");
        registry.add("gateway.bootstrap.rate-limits[0].limit", () -> "5");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void overviewReflectsTheConfiguredTopology() {
        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.services").isEqualTo(1)
                .jsonPath("$.instances").isEqualTo(1)
                .jsonPath("$.routes").isEqualTo(1)
                .jsonPath("$.rateLimits").isEqualTo(1);
    }

    @Test
    void overviewCarriesTheHeadlineMetricsTheSpecAsksFor() {
        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.requestCount").isNumber()
                .jsonPath("$.errorCount").isNumber()
                .jsonPath("$.errorRate").isNumber()
                .jsonPath("$.qps").isNumber()
                .jsonPath("$.p50Ms").isNumber()
                .jsonPath("$.p95Ms").isNumber()
                .jsonPath("$.p99Ms").isNumber();
    }

    /**
     * The counts must be real, not placeholders. This instance points at {@code 127.0.0.1:1} — nothing listens
     * there — so one chat request is guaranteed to fail upstream while still being a counted request. If the
     * counters were broken the overview would keep reporting zeros and this would fail.
     */
    @Test
    void overviewCountsARequestThatFailedUpstream() {
        client().post().uri("/v1/chat/completions")
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"alias\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isEqualTo(502);

        // The request timer is written from the pipeline's `doFinally`, which runs when the error has finished
        // propagating — in practice just after the response. Give it a moment rather than assuming ordering.
        awaitUntil(() -> overviewField("requestCount") >= 1, "requestCount never moved above zero");
        assertTrue(overviewField("errorCount") >= 1, "a 502 is an error");
        assertTrue(overviewDouble("errorRate") > 0.0, "errorRate follows from errorCount");
    }

    @Test
    void aRequestThatNeverReachesThePipelineIsStillCounted() {
        // An unknown model fails in RouteResolver, before the pipeline writes any timer. If the handler did not
        // record it, a gateway answering nothing but 404s would report a zero error rate.
        long requests = overviewField("requestCount");
        long errors = overviewField("errorCount");

        client().post().uri("/v1/chat/completions")
                .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"no-such-alias\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isNotFound();

        awaitUntil(() -> overviewField("requestCount") > requests, "a 404 was not counted as a request");
        assertTrue(overviewField("errorCount") > errors, "a 404 is an error");
    }

    private long overviewField(String name) {
        Number value = client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody(JsonNode.class)
                .returnResult().getResponseBody()
                .get(name).numberValue();
        return value == null ? 0 : value.longValue();
    }

    private double overviewDouble(String name) {
        JsonNode node = client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody(JsonNode.class)
                .returnResult().getResponseBody();
        return node.get(name).doubleValue();
    }

    private static void awaitUntil(java.util.function.BooleanSupplier condition, String message) {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        throw new AssertionError(message);
    }

    /**
     * {@code latestVersion} must be the newest row in the database, not a copy of {@code appliedVersion}: the
     * whole point of putting both on the page is to show a replica that has fallen behind.
     */
    @Test
    void overviewReportsTheDatabaseVersionSeparatelyFromTheAppliedOne() {
        int published = configService.publish(holder.current(), "from the test", "test");

        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.latestVersion").isEqualTo(published);
    }

    @Test
    void servicesListTheirInstancesWithHealthAndCircuitState() {
        client().get().uri("/admin/api/services")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].name").isEqualTo("svc")
                .jsonPath("$[0].instances[0].name").isEqualTo("i-1")
                .jsonPath("$[0].instances[0].health").isEqualTo("UNKNOWN")
                .jsonPath("$[0].instances[0].circuitState").isEqualTo("CLOSED");
    }

    @Test
    void routesAndRateLimitsAreListed() {
        client().get().uri("/admin/api/routes")
                .exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[0].modelAlias").isEqualTo("alias");

        client().get().uri("/admin/api/ratelimits")
                .exchange().expectStatus().isOk()
                .expectBody().jsonPath("$[0].limit").isEqualTo(5);
    }

    @Test
    void circuitsListEveryInstance() {
        client().get().uri("/admin/api/circuits")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].instance").isEqualTo("i-1")
                .jsonPath("$[0].state").isEqualTo("CLOSED");
    }
}
