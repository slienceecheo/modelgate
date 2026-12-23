package com.modelgate.boot;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class MultiProtocolEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:multiproto;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");

        registry.add("gateway.bootstrap.services[0].name", () -> "openai-svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.services[1].name", () -> "anthropic-svc");
        registry.add("gateway.bootstrap.services[1].adapter-type", () -> "anthropic");
        registry.add("gateway.bootstrap.services[2].name", () -> "gemini-svc");
        registry.add("gateway.bootstrap.services[2].adapter-type", () -> "gemini");
        registry.add("gateway.bootstrap.services[3].name", () -> "ollama-svc");
        registry.add("gateway.bootstrap.services[3].adapter-type", () -> "ollama");

        String[] services = {"openai-svc", "anthropic-svc", "gemini-svc", "ollama-svc"};
        String[] models = {"gpt-4o-mini", "claude-3-5-sonnet", "gemini-1.5-flash", "llama3.1"};
        for (int i = 0; i < services.length; i++) {
            final int index = i;
            registry.add("gateway.bootstrap.instances[" + i + "].name", () -> services[index] + "-1");
            registry.add("gateway.bootstrap.instances[" + i + "].service", () -> services[index]);
            registry.add("gateway.bootstrap.instances[" + i + "].base-url",
                    () -> "http://127.0.0.1:" + StubUpstream.start());
            registry.add("gateway.bootstrap.instances[" + i + "].model-name", () -> models[index]);
            registry.add("gateway.bootstrap.routes[" + i + "].model-alias", () -> models[index]);
            registry.add("gateway.bootstrap.routes[" + i + "].service", () -> services[index]);
        }
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    private void assertChat(String model, String expected) {
        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"model\":\"" + model
                        + "\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.choices[0].message.content").isEqualTo(expected);
    }

    @Test
    void allFourProtocolsAnswerThroughTheSameGatewayEndpoint() {
        assertChat("gpt-4o-mini", "hello");
        assertChat("claude-3-5-sonnet", "hello from claude");
        assertChat("gemini-1.5-flash", "hello from gemini");
        assertChat("llama3.1", "hello from ollama");
    }
}
