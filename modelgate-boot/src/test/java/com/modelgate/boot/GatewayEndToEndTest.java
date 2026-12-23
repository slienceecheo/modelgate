package com.modelgate.boot;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GatewayEndToEndTest {

    private static final String CHAT_BODY =
            "{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

    @LocalServerPort
    int port;

    private WebTestClient client;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.bootstrap.services[0].name", () -> "stub");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.services[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.instances[0].name", () -> "stub-1");
        registry.add("gateway.bootstrap.instances[0].service", () -> "stub");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:" + StubUpstream.port());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[0].weight", () -> "1");
        registry.add("gateway.bootstrap.instances[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].service", () -> "stub");
        registry.add("gateway.bootstrap.routes[0].priority", () -> "1");
        registry.add("gateway.bootstrap.routes[0].enabled", () -> "true");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.dispose();
    }

    @BeforeEach
    void setUp() {
        client = WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void nonStreamChatReturnsOpenAiShape() {
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(CHAT_BODY)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.APPLICATION_JSON)
                .expectBody()
                .jsonPath("$.object").isEqualTo("chat.completion")
                .jsonPath("$.choices[0].message.content").isEqualTo("hello")
                .jsonPath("$.usage.total_tokens").isEqualTo(12);
    }

    @Test
    void unknownModelReturns404WithErrorShape() {
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"nope\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isNotFound()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("model_not_found");
    }

    @Test
    void upstreamFailureReturns502WithErrorShape() {
        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"FAIL\"}]}")
                .exchange()
                .expectStatus().isEqualTo(502)
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("upstream_error");
    }

    @Test
    void modelsEndpointListsRoutes() {
        client.get().uri("/v1/models")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.data[0].id").isEqualTo("gpt-4o-mini");
    }

    @Test
    void requestIdIsEchoed() {
        client.post().uri("/v1/chat/completions")
                .header("X-Request-Id", "req-123")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(CHAT_BODY)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().valueEquals("X-Request-Id", "req-123");
    }
}
