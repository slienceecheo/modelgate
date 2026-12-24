package com.modelgate.boot;

import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * A stand-in for a real model server. Started per test class by {@link #start(int)} and torn down by
 * {@link #stop()} in that class's {@code @AfterAll}; a shared static instance was tempting and wrong, because
 * the first test class to finish would shut it down under the feet of the next one.
 */
public final class StubUpstream {

    public static final String NON_STREAM_BODY = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\","
            + "\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
            + "\"message\":{\"role\":\"assistant\",\"content\":\"hello\"},\"finish_reason\":\"stop\"}],"
            + "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}";

    public static final String STREAM_BODY = """
            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}

            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":"你"},"finish_reason":null}]}

            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":"好"},"finish_reason":null}]}

            data: {"id":"c1","object":"chat.completion.chunk","model":"gpt-4o-mini","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

            data: [DONE]

            """;

    private static DisposableServer server;

    private StubUpstream() {
    }

    /** Anthropic's {@code /v1/messages} response. */
    public static final String ANTHROPIC_BODY = "{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\","
            + "\"content\":[{\"type\":\"text\",\"text\":\"hello from claude\"}],"
            + "\"stop_reason\":\"end_turn\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}";

    /** Gemini's {@code :generateContent} response. */
    public static final String GEMINI_BODY = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hello from gemini\"}]},"
            + "\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":4,\"candidatesTokenCount\":2}}";

    /** Ollama's {@code /api/chat} response. */
    public static final String OLLAMA_BODY = "{\"model\":\"llama3.1\","
            + "\"message\":{\"role\":\"assistant\",\"content\":\"hello from ollama\"},"
            + "\"done\":true,\"prompt_eval_count\":3,\"eval_count\":2}";

    /** Start a stub and return its port. Call {@link #stop()} when the class is finished. */
    public static synchronized int start() {
        if (server != null) {
            return port();
        }
        server = HttpServer.create()
                .host("127.0.0.1").port(0)
                .route(routes -> routes
                        .post("/v1/chat/completions", (req, res) ->
                                req.receive().aggregate().asString().flatMap(body -> {
                                    if (body.contains("\"content\":\"FAIL\"")) {
                                        return res.status(503).header("Content-Type", "application/json")
                                                .sendString(Mono.just("{\"error\":\"upstream busy\"}")).then();
                                    }
                                    // A streaming request that never produces a first frame: the gateway must
                                    // cut it off with its first-token budget instead of hanging.
                                    if (body.contains("\"content\":\"SILENT\"") && body.contains("\"stream\":true")) {
                                        return res.header("Content-Type", "text/event-stream;charset=UTF-8")
                                                .sendString(Mono.never()).then();
                                    }
                                    if (body.contains("\"stream\":true")) {
                                        return res.header("Content-Type", "text/event-stream;charset=UTF-8")
                                                .sendString(Mono.just(STREAM_BODY), StandardCharsets.UTF_8).then();
                                    }
                                    return res.header("Content-Type", "application/json;charset=UTF-8")
                                            .sendString(Mono.just(NON_STREAM_BODY), StandardCharsets.UTF_8).then();
                                }))
                        .post("/v1/messages", (req, res) -> {
                            req.receive().aggregate().asString().then();
                            return res.header("Content-Type", "application/json;charset=UTF-8")
                                    .sendString(Mono.just(ANTHROPIC_BODY), StandardCharsets.UTF_8).then();
                        })
                        .post("/v1beta/models/gemini-1.5-flash:generateContent", (req, res) -> {
                            req.receive().aggregate().asString().then();
                            return res.header("Content-Type", "application/json;charset=UTF-8")
                                    .sendString(Mono.just(GEMINI_BODY), StandardCharsets.UTF_8).then();
                        })
                        .post("/api/chat", (req, res) -> {
                            req.receive().aggregate().asString().then();
                            return res.header("Content-Type", "application/json;charset=UTF-8")
                                    .sendString(Mono.just(OLLAMA_BODY), StandardCharsets.UTF_8).then();
                        }))
                .bindNow();
        return port();
    }

    public static synchronized int port() {
        return ((InetSocketAddress) server.address()).getPort();
    }

    public static synchronized void stop() {
        if (server != null) {
            server.disposeNow();
            server = null;
        }
    }
}
