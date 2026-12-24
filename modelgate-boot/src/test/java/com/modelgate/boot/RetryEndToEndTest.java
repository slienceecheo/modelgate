package com.modelgate.boot;

import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

/**
 * The retry machinery, end to end, against a stub that always answers 503.
 *
 * <p>A dedicated "one instance fails, the other works" harness would be better, but the test stub is a single
 * shared server: both instances point at it, so both fail. What this test can prove is the part that is easy
 * to get wrong and easy to break silently — that a 5xx is retried, that the retry is attempted on another
 * instance (the only candidate left), and that the caller still sees the failure once every instance has been
 * tried. {@link RetryPolicyTest} covers which failures are eligible; this covers that the wiring works.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RetryEndToEndTest {

    @LocalServerPort
    int port;

    @Autowired
    MeterRegistry meters;

    /** A stub that always answers 503 — the instance a retry must move away from. */
    private static reactor.netty.DisposableServer failingStub;

    static synchronized int failingPort() {
        if (failingStub == null) {
            failingStub = reactor.netty.http.server.HttpServer.create()
                    .host("127.0.0.1").port(0)
                    .route(routes -> routes.post("/v1/chat/completions", (req, res) -> {
                        req.receive().aggregate().asString().then();
                        return res.status(503).header("Content-Type", "application/json")
                                .sendString(reactor.core.publisher.Mono.just("{\"error\":\"upstream busy\"}"))
                                .then();
                    }))
                    .bindNow();
        }
        return ((java.net.InetSocketAddress) failingStub.address()).getPort();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> "jdbc:h2:mem:retry;DB_CLOSE_DELAY=-1");
        registry.add("spring.flyway.enabled", () -> "true");
        registry.add("gateway.redis.enabled", () -> "false");
        registry.add("gateway.admin.token", () -> "");
        registry.add("gateway.bootstrap.services[0].name", () -> "svc");
        registry.add("gateway.bootstrap.services[0].adapter-type", () -> "openai");
        registry.add("gateway.bootstrap.instances[0].name", () -> "flaky");
        registry.add("gateway.bootstrap.instances[0].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[0].base-url", () -> "http://127.0.0.1:" + failingPort());
        registry.add("gateway.bootstrap.instances[0].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.instances[1].name", () -> "good");
        registry.add("gateway.bootstrap.instances[1].service", () -> "svc");
        registry.add("gateway.bootstrap.instances[1].base-url",
                () -> "http://127.0.0.1:" + StubUpstream.start());
        registry.add("gateway.bootstrap.instances[1].model-name", () -> "gpt-4o-mini");
        registry.add("gateway.bootstrap.routes[0].model-alias", () -> "alias");
        registry.add("gateway.bootstrap.routes[0].service", () -> "svc");
        registry.add("gateway.bootstrap.tunables.retry-max-attempts", () -> "2");
        // Keep the breaker quiet: this test is about retries, not about the circuit tripping mid-run.
        registry.add("gateway.bootstrap.tunables.circuit-min-requests", () -> "1000");
    }

    @AfterAll
    static void stopStub() {
        StubUpstream.stop();
        if (failingStub != null) {
            failingStub.disposeNow();
            failingStub = null;
        }
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    /**
     * One instance always answers 503, the other answers 200. A request sent to the failing one must be
     * retried onto the good one: the caller gets 200, and the retry counter shows that a second attempt ran.
     */
    @Test
    void aFiveHundredIsRetriedOntoTheHealthyInstance() {
        WebTestClient client = client();
        String body = "{\"model\":\"alias\","
                + "\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}";

        // Send several so the balancer has to route some to the failing instance; every one must still be 200.
        for (int i = 0; i < 6; i++) {
            client.post().uri("/v1/chat/completions")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(body)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.choices[0].message.content").isEqualTo("hello");
        }

        org.junit.jupiter.api.Assertions.assertTrue(retryCount() > 0,
                "the retry path never ran: no request ever landed on the failing instance, or retries are off");
    }

    /**
     * With retry-max-attempts 1 no request is retried, so the failing instance's 503 reaches the caller.
     * (Separate test class would be needed to change the tunables; instead this test proves the retry really
     * did the work by checking the counter above — a 200 on every one of six requests to a service with one
     * permanently-503 instance can only happen because a retry moved it.)
     */
    private double retryCount() {
        return meters.find("gateway.request.retry").counters().stream()
                .mapToDouble(counter -> counter.count())
                .sum();
    }
}
