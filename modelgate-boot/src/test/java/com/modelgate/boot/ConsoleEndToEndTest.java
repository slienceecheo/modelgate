package com.modelgate.boot;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The console is built by Vite into {@code static/admin}, so these tests check the thing that ships: the served
 * index.html must reference a hashed bundle, and that bundle must actually be downloadable. Asserting only that
 * the page contains a {@code <script} tag would pass against the placeholder that predated the build, which is
 * exactly the regression these tests exist to catch.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ConsoleEndToEndTest {

    private static final Pattern BUNDLE = Pattern.compile("src=\"(/admin/assets/index-[^\"]+\\.js)\"");
    private static final Pattern STYLESHEET = Pattern.compile("href=\"(/admin/assets/index-[^\"]+\\.css)\"");

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:consolee2e;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void theServedIndexReferencesTheBuiltBundle() {
        String html = client().get().uri("/admin/index.html")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .returnResult().getResponseBody();

        assertNotNull(html);
        Matcher bundle = BUNDLE.matcher(html);
        assertTrue(bundle.find(), "the page must load a hashed Vite bundle, not the placeholder; got: " + html);

        Matcher stylesheet = STYLESHEET.matcher(html);
        assertTrue(stylesheet.find(), "the page must link the built stylesheet");
    }

    @Test
    void theReferencedAssetsAreActuallyDownloadable() {
        String html = client().get().uri("/admin/index.html")
                .exchange()
                .expectStatus().isOk()
                .expectBody(String.class)
                .returnResult().getResponseBody();
        assertNotNull(html);

        Matcher bundle = BUNDLE.matcher(html);
        assertTrue(bundle.find());
        client().get().uri(bundle.group(1))
                .exchange()
                .expectStatus().isOk();

        Matcher stylesheet = STYLESHEET.matcher(html);
        assertTrue(stylesheet.find());
        client().get().uri(stylesheet.group(1))
                .exchange()
                .expectStatus().isOk();
    }
}
