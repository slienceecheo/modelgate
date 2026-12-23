package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConsoleServingTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:console;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "secret-token");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void adminIndexIsServedWithoutAToken() {
        client().get().uri("/admin/index.html")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void adminRootRedirectsToTheIndex() {
        client().get().uri("/admin")
                .exchange()
                .expectStatus().is3xxRedirection();
    }

    @Test
    void adminApiStillRequiresTheToken() {
        client().get().uri("/admin/api/overview")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void theDataPlaneIsNeverGuarded() {
        client().get().uri("/v1/models")
                .exchange()
                .expectStatus().isOk();
    }
}
