package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;
import reactor.test.StepVerifier;

import java.net.InetSocketAddress;
import java.util.Map;

class HttpHealthProbeTest {

    private final HttpHealthProbe probe = new HttpHealthProbe(WebClient.builder().build());

    private static ConfigSnapshot.InstanceDef instance(int port, String healthPath) {
        return new ConfigSnapshot.InstanceDef("a", "svc", "http://127.0.0.1:" + port, "m", 1, true,
                healthPath, Map.of());
    }

    @Test
    void twoHundredIsHealthy() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(routes -> routes.get("/health",
                        (req, res) -> res.status(200).sendString(Mono.just("ok")).then()))
                .bindNow();
        try {
            int port = ((InetSocketAddress) server.address()).getPort();
            StepVerifier.create(probe.probe(instance(port, "/health")))
                    .expectNext(true).verifyComplete();
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void fiveHundredIsUnhealthy() {
        DisposableServer server = HttpServer.create().host("127.0.0.1").port(0)
                .route(routes -> routes.get("/health", (req, res) -> res.status(500).then()))
                .bindNow();
        try {
            int port = ((InetSocketAddress) server.address()).getPort();
            StepVerifier.create(probe.probe(instance(port, "/health")))
                    .expectNext(false).verifyComplete();
        } finally {
            server.disposeNow();
        }
    }

    @Test
    void connectionRefusedIsUnhealthyRatherThanAnError() {
        StepVerifier.create(probe.probe(instance(1, "/health")))
                .expectNext(false).verifyComplete();
    }

    @Test
    void instanceWithoutAHealthPathDoesNotProduceAVerdict() {
        StepVerifier.create(probe.probe(instance(1, null)))
                .verifyComplete();
    }
}
