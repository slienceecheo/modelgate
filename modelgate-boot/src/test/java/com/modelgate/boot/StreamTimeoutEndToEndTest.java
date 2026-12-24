package com.modelgate.boot;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * The streaming budgets are not schema-only any more.
 *
 * <p>The unit test ({@code ChatPipelineStreamTimeoutTest}) pins the two phases on an adapter that never
 * answers. This one goes through the whole HTTP stack: a real request to a real stub that holds the stream
 * open and never writes a frame, with the budget set to a fraction of a second, must come back as a 504
 * with the {@code upstream_timeout} code rather than a connection that hangs for the client-wide 30 s.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class StreamTimeoutEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:timeout;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "i-1");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url",
                () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
        // Short enough that the test is quick, long enough that scheduling jitter cannot trip it early.
        registry.add("gateway.bootstrap.tunables.first-token-timeout-ms", () -> "200");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void aStreamingRequestWithNoFirstTokenIsCutOffWithA504() {
        String body = "{\"model\":\"alias\",\"stream\":true,"
                + "\"messages\":[{\"role\":\"user\",\"content\":\"SILENT\"}]}";

        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange()
                .expectStatus().isEqualTo(504)
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("upstream_timeout")
                .jsonPath("$.error.type").isEqualTo("server_error");
    }

    @Test
    void aHealthyStreamStillCompletes() {
        String body = "{\"model\":\"alias\",\"stream\":true,"
                + "\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange()
                .expectStatus().isOk();
    }
}
