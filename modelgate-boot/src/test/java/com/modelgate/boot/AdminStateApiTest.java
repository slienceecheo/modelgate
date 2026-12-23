package com.modelgate.boot;

import com.modelgate.control.ConfigService;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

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
