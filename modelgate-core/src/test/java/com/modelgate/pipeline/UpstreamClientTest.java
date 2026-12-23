package com.modelgate.pipeline;

import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class UpstreamClientTest {

    private final UpstreamClient client = new UpstreamClient(WebClient.builder().build());

    private static int portOf(DisposableServer server) {
        return ((InetSocketAddress) server.address()).getPort();
    }

    private static UpstreamRequest request(String baseUrl) {
        return new UpstreamRequest(baseUrl + "/v1/chat/completions",
                Map.of("Content-Type", "application/json"), "{}");
    }

    @Test
    void postReturnsStatusAndBody() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(routes -> routes.post("/v1/chat/completions", (req, res) ->
                        res.header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"ok\":true}")).then()))
                .bindNow();
        try {
            UpstreamResponse response = client.post(request("http://127.0.0.1:" + portOf(server))).block();

            assertNotNull(response);
            assertEquals(200, response.status());
            assertEquals("{\"ok\":true}", response.body());
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void postStreamYieldsSsePayloads() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(routes -> routes.post("/v1/chat/completions", (req, res) ->
                        res.header("Content-Type", "text/event-stream")
                                .sendString(Mono.just("data: {\"a\":1}\n\ndata: [DONE]\n\n")).then()))
                .bindNow();
        try {
            List<String> payloads = client.postStream(request("http://127.0.0.1:" + portOf(server)))
                    .collectList().block();

            assertEquals(List.of("{\"a\":1}", "[DONE]"), payloads);
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void postStreamEmitsErrorOnNon2xx() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(routes -> routes.post("/v1/chat/completions", (req, res) ->
                        res.status(503).header("Content-Type", "application/json")
                                .sendString(Mono.just("{\"error\":\"busy\"}")).then()))
                .bindNow();
        try {
            UpstreamException failure = assertThrows(UpstreamException.class,
                    () -> client.postStream(request("http://127.0.0.1:" + portOf(server))).collectList().block());

            assertEquals(503, failure.status());
            assertEquals("{\"error\":\"busy\"}", failure.body());
        } finally {
            server.disposeNow();
        }
    }
}
