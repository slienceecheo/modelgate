package com.modelgate.boot;

import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.net.InetSocketAddress;

/**
 * A stand-in for a real model server. It answers on the OpenAI chat path, and it deliberately has only three
 * behaviours: succeed, fail with 503, or stream — enough to exercise the gateway without any model or API key.
 */
public final class StubUpstream {

    public static final String NON_STREAM_BODY = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\","
            + "\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
            + "\"message\":{\"role\":\"assistant\",\"content\":\"hello\"},\"finish_reason\":\"stop\"}],"
            + "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}";

    private static final DisposableServer SERVER = HttpServer.create()
            .host("127.0.0.1").port(0)
            .route(routes -> routes.post("/v1/chat/completions", (req, res) ->
                    req.receive().aggregate().asString().flatMap(body -> {
                        if (body.contains("\"content\":\"FAIL\"")) {
                            return res.status(503).header("Content-Type", "application/json")
                                    .sendString(Mono.just("{\"error\":\"upstream busy\"}")).then();
                        }
                        return res.header("Content-Type", "application/json")
                                .sendString(Mono.just(NON_STREAM_BODY)).then();
                    })))
            .bindNow();

    private StubUpstream() {
    }

    public static int port() {
        return ((InetSocketAddress) SERVER.address()).getPort();
    }

    public static void dispose() {
        SERVER.disposeNow();
    }
}
