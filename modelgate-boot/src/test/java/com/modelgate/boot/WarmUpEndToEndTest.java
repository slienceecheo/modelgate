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
 * The warm-up ramp, end to end: a rule with a warm-up admits far fewer requests at the start of the window
 * than its configured limit.
 *
 * <p>Limit 100, window 60 s, warm-up 60 s. On the first request the scaled limit is 1, so of twenty attempts
 * only one should pass. Without a ramp all twenty would pass — so the assertion is not vacuous.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WarmUpEndToEndTest {

    @LocalServerPort
    int port;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:warmup;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "a");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url",
                () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "m");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
        registry.add("gateway.bootstrap.rate-limits[0].scope", () -> "instance");
        registry.add("gateway.bootstrap.rate-limits[0].target", () -> "a");
        registry.add("gateway.bootstrap.rate-limits[0].algorithm", () -> "sliding-window");
        registry.add("gateway.bootstrap.rate-limits[0].limit", () -> "100");
        registry.add("gateway.bootstrap.rate-limits[0].window-ms", () -> "60000");
        registry.add("gateway.bootstrap.rate-limits[0].warmup-ms", () -> "60000");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Test
    void aWarmUpRuleAdmitsFarFewerThanItsConfiguredLimitAtTheStart() {
        WebTestClient client = client();
        String body = "{\"model\":\"alias\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

        int admitted = 0;
        int refused = 0;
        for (int i = 0; i < 20; i++) {
            int status = client.post().uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(body)
                    .exchange()
                    .returnResult(String.class)
                    .getStatus().value();
            if (status == 200) {
                admitted++;
            } else if (status == 429) {
                refused++;
            }
        }

        // With limit 100 and no warm-up, all 20 would be admitted. The ramp starts at 1, so nearly all are
        // refused — this is what proves the decorator is actually in the chain.
        org.junit.jupiter.api.Assertions.assertTrue(admitted <= 2,
                "a warm-up ramp should admit only ~1 request at the start, admitted=" + admitted);
        org.junit.jupiter.api.Assertions.assertTrue(refused >= 18,
                "the rest should be refused with 429, refused=" + refused);
    }
}
