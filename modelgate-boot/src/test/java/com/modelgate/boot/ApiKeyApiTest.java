package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.List;
import java.util.Map;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApiKeyApiTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:apikeyapi;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> listKeys(WebTestClient client) {
        return client.get().uri("/admin/api/apikeys")
                .exchange()
                .expectStatus().isOk()
                .expectBody(List.class)
                .returnResult().getResponseBody();
    }

    @Test
    void aKeyCanBeCreatedListedAndDeleted() {
        WebTestClient client = client();

        client.post().uri("/admin/api/apikeys")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"ci\",\"key\":\"sk-test-123\"}")
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.name").isEqualTo("ci")
                .jsonPath("$.keyHash").isEqualTo("e0dbaa0c6455768b");

        List<Map<String, Object>> created = listKeys(client);
        Map<String, Object> row = created.stream()
                .filter(entry -> "ci".equals(entry.get("name")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("the created key is not in the list"));

        int id = ((Number) row.get("id")).intValue();
        client.delete().uri("/admin/api/apikeys/" + id)
                .exchange()
                .expectStatus().isNoContent();

        boolean stillThere = listKeys(client).stream().anyMatch(entry -> "ci".equals(entry.get("name")));
        org.junit.jupiter.api.Assertions.assertFalse(stillThere, "the deleted key is still listed");
    }

    @Test
    void registeringTheSameKeyTwiceIsAConflictNotAServerError() {
        WebTestClient client = client();

        client.post().uri("/admin/api/apikeys")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"dup\",\"key\":\"sk-dup-1\"}")
                .exchange()
                .expectStatus().isCreated();

        client.post().uri("/admin/api/apikeys")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"dup-again\",\"key\":\"sk-dup-1\"}")
                .exchange()
                .expectStatus().isEqualTo(409)
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("duplicate_key");
    }

    @Test
    void aUtf8NameSurvivesAPlainTextContentType() {
        client().post().uri("/admin/api/apikeys")
                .contentType(MediaType.TEXT_PLAIN)
                .bodyValue("{\"name\":\"\u5f20\u4e09\",\"key\":\"sk-enc-1\"}")
                .exchange()
                .expectStatus().isCreated()
                .expectBody()
                .jsonPath("$.name").isEqualTo("\u5f20\u4e09");
    }

    @Test
    void anOverlongNameIsABadRequestNotAServerError() {
        String name = "x".repeat(200);
        client().post().uri("/admin/api/apikeys")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"name\":\"" + name + "\",\"key\":\"sk-long-1\"}")
                .exchange()
                .expectStatus().isBadRequest()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("invalid_payload");
    }

    @Test
    void deletingAnUnknownKeyIs404() {
        client().delete().uri("/admin/api/apikeys/999999")
                .exchange()
                .expectStatus().isNotFound()
                .expectBody()
                .jsonPath("$.error.code").isEqualTo("unknown_key");
    }
}
