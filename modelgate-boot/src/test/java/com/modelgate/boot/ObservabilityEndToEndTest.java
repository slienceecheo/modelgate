package com.modelgate.boot;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    MeterRegistry meters;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:observe;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("management.endpoints.web.exposure.include", () -> "prometheus,health");
        registry.add("management.endpoint.prometheus.enabled", () -> "true");
        registry.add("management.prometheus.metrics.export.enabled", () -> "true");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "a");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url",
                () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void aSuccessfulCallProducesARequestTimerAndTokenCounters() {
        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"alias\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk();

        Timer timer = meters.find("gateway.request.duration").tag("outcome", "success").timer();
        assertNotNull(timer, "a successful request must be timed");
        assertTrue(timer.count() >= 1);

        assertNotNull(meters.find("gateway.tokens").tags("model", "gpt-4o-mini", "type", "prompt").counter(),
                "the prompt-token counter must exist after a call that reported usage");
    }

    @Test
    void thePrometheusEndpointExposesTheMeters() {
        client().get().uri("/actuator/prometheus")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .value(body -> assertTrue(body.contains("gateway"),
                        "the gateway's meters must be scrapable"));
    }
}
