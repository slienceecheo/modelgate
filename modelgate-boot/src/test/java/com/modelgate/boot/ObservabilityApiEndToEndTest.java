package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityApiEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:obsapi;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "t");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void callsCanBePaged() {
        client().get().uri("/admin/api/calls?offset=0&limit=10")
                .header("X-Admin-Token", "t")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.records").isArray()
                .jsonPath("$.total").isNumber();
    }

    @Test
    void aPriceCanBeWrittenAndReadBack() {
        WebTestClient client = client();

        client.put().uri("/admin/api/pricing/gpt-4o-mini")
                .header("X-Admin-Token", "t")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue("{\"inputPerMtok\":0.15,\"outputPerMtok\":0.60,\"currency\":\"USD\"}")
                .exchange()
                .expectStatus().isCreated();

        client.get().uri("/admin/api/pricing")
                .header("X-Admin-Token", "t")
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$[0].model").isEqualTo("gpt-4o-mini");
    }
}
