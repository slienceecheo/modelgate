package com.modelgate.boot;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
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
 * A request that never reached an upstream is a rejection, not a call: it is counted in the request timer
 * (outcome {@code rejected}, instance and adapter empty because there was no instance) and never written to
 * {@code call_record}.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RejectedRequestEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    MeterRegistry meters;

    @Autowired
    com.modelgate.observe.CallRecordRepository calls;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:rejected;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        // A service with no instances: any request for it raises NoAvailableInstanceException.
        registry.add("gateway.bootstrap.services[0].name", () -> "empty-svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "nobody");
        registry.add("gateway.bootstrap.routes[0].service", () -> "empty-svc");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void aRejectedRequestIsCountedButNotWrittenToHistory() {
        long before = calls.count();

        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"nobody\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isEqualTo(503);

        Timer rejected = meters.find("gateway.request.duration").tag("outcome", "rejected").timer();
        assertNotNull(rejected, "a 503 must be timed with outcome=rejected");
        assertTrue(rejected.count() >= 1);

        assertEquals(before, calls.count(),
                "a request that never reached an instance must not be written to call_record");
    }
}
