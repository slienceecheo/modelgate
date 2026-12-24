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
 * The data-plane gate end to end, with {@code gateway.auth.enabled=true}.
 *
 * <p>Off by default and documented as such; this test is the other half: when an operator turns it on, a
 * caller with no key (or an unregistered one) gets 401 from /v1/**, and a key registered through the console's
 * admin API is accepted immediately — the allow-list is refreshed on the write, not by restarting.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DataPlaneAuthEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:authgate;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "admin-token");
        registry.add("gateway.auth.enabled", () -> "true");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "i-1");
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

    private static final String CHAT = "{\"model\":\"alias\","
            + "\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

    @Test
    void aCallerWithNoKeyIsRejected() {
        client().post().uri("/v1/chat/completions")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(CHAT)
                .exchange()
                .expectStatus().isUnauthorized()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("invalid_api_key");
    }

    @Test
    void anUnregisteredKeyIsRejected() {
        client().post().uri("/v1/chat/completions")
                .header("X-Api-Key", "sk-never-registered")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(CHAT)
                .exchange()
                .expectStatus().isUnauthorized();
    }

    /**
     * Register through the admin API, then use the key immediately. The allow-list is a snapshot refreshed on
     * the write, so this also pins that the refresh actually happens.
     */
    @Test
    void aKeyRegisteredThroughTheAdminApiWorksOnTheNextRequest() {
        WebTestClient client = client();

        client.post().uri("/admin/api/apikeys")
                .header("X-Admin-Token", "admin-token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"e2e\",\"key\":\"sk-registered-1\"}")
                .exchange()
                .expectStatus().isCreated();

        client.post().uri("/v1/chat/completions")
                .header("X-Api-Key", "sk-registered-1")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(CHAT)
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void deletingTheKeyMakesItStopWorking() {
        WebTestClient client = client();

        client.post().uri("/admin/api/apikeys")
                .header("X-Admin-Token", "admin-token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"e2e-del\",\"key\":\"sk-registered-2\"}")
                .exchange()
                .expectStatus().isCreated();

        client.get().uri("/admin/api/apikeys")
                .header("X-Admin-Token", "admin-token")
                .exchange()
                .expectStatus().isOk()
                .expectBodyList(java.util.Map.class)
                .returnResult().getResponseBody().stream()
                .filter(row -> "e2e-del".equals(row.get("name")))
                .findFirst()
                .ifPresent(row -> client.delete().uri("/admin/api/apikeys/" + row.get("id"))
                        .header("X-Admin-Token", "admin-token")
                        .exchange()
                        .expectStatus().isNoContent());

        client.post().uri("/v1/chat/completions")
                .header("X-Api-Key", "sk-registered-2")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(CHAT)
                .exchange()
                .expectStatus().isUnauthorized();
    }
}
