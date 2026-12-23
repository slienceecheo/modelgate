package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AdminConfigEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:admincfg;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "test-admin-token");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "a");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:19998");
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "m");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void versionsCanBeListedAndAppliedVersionIsReported() {
        WebTestClient client = client();

        client.get().uri("/admin/api/applied-version")
                .header("X-Admin-Token", "test-admin-token")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.version").isNumber()
                .jsonPath("$.latestInDatabase").isNumber();

        client.get().uri("/admin/api/versions")
                .header("X-Admin-Token", "test-admin-token")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.versions").isArray();
    }

    @Test
    void anEmptyVersionTableReportsZeroRatherThanFailing() {
        client().get().uri("/admin/api/applied-version")
                .header("X-Admin-Token", "test-admin-token")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.version").isEqualTo(0)
                .jsonPath("$.latestInDatabase").isEqualTo(0);
    }

    @Test
    void publishingCreatesAVersionAndMovesTheAppliedVersion() {
        WebTestClient client = client();

        client.post().uri("/admin/api/versions")
                .header("X-Admin-Token", "test-admin-token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"description\":\"first\",\"services\":[{\"name\":\"svc\",\"adapterType\":\"openai\"}]}")
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.appliedVersion").isNumber();
    }

    @Test
    void rollbackToAnUnknownVersionIsRejected() {
        client().post().uri("/admin/api/versions/999/rollback")
                .header("X-Admin-Token", "test-admin-token")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("unknown_version");
    }

    @Test
    void aWrongAdminTokenIsRejectedWhenATokenIsConfigured() {
        WebTestClient client = client();

        client.post().uri("/admin/api/versions")
                .header("X-Admin-Token", "definitely-not-the-token")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"services\":[]}")
                .exchange()
                .expectStatus().isUnauthorized()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("unauthorized");
    }
}
