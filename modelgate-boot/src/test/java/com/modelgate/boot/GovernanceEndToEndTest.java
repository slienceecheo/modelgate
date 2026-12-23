package com.modelgate.boot;

import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.circuit.CircuitState;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class GovernanceEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    CircuitBreakerRegistry circuits;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("gateway.bootstrap.services[0].name", () -> "stub");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.services[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.instances[0].name", () -> "broken");
        registry.add("gateway.bootstrap.instances[0].service", () -> "stub");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:1");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[0].weight", () -> "1");
        registry.add("gateway.bootstrap.instances[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.instances[1].name", () -> "stub-1");
        registry.add("gateway.bootstrap.instances[1].service", () -> "stub");
        registry.add("gateway.bootstrap.instances[1].base-url", () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[1].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[1].weight", () -> "1");
        registry.add("gateway.bootstrap.instances[1].enabled", () -> "true");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].service", () -> "stub");
        registry.add("gateway.bootstrap.routes[0].priority", () -> "1");
        registry.add("gateway.bootstrap.routes[0].enabled", () -> "true");
        registry.add("gateway.bootstrap.tunables.circuit-min-requests", () -> "5");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    private static final String CHAT_BODY =
            "{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

    @Test
    void aBrokenInstanceIsSkippedOnceItsCircuitOpens() {
        WebTestClient client = client();
        for (int i = 0; i < 12; i++) {
            client.post().uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON).bodyValue(CHAT_BODY)
                    .exchange();
        }

        assertEquals(CircuitState.OPEN, circuits.forInstance("broken").snapshot().state());
        assertEquals(CircuitState.CLOSED, circuits.forInstance("stub-1").snapshot().state(),
                "the healthy instance must not be tripped by the broken one's failures; stub-1 saw "
                        + circuits.forInstance("stub-1").snapshot().windowFailures() + " failures out of "
                        + circuits.forInstance("stub-1").snapshot().windowRequests());

        client.post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON).bodyValue(CHAT_BODY)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.choices[0].message.content").isEqualTo("hello");
    }

    @Test
    void streamFailureIsRecordedOnCircuit() throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        HttpRequest request = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + port + "/v1/chat/completions"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                        "{\"model\":\"gpt-4o-mini\",\"stream\":true,"
                                + "\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}"))
                .build();

        for (int i = 0; i < 4; i++) {
            http.send(request, HttpResponse.BodyHandlers.ofString());
        }

        assertTrue(circuits.forInstance("broken").snapshot().windowFailures() > 0,
                "a streaming request must feed the breaker just like a non-streaming one");
    }
}
