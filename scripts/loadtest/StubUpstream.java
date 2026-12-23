import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * A multi-threaded stand-in for a model server, for load testing the gateway.
 *
 * <p>Why not {@code scripts/fake-upstream.py}: that one is a single-threaded {@code HTTPServer} with HTTP/1.1
 * keep-alive, so it serves one connection at a time — under concurrency the numbers would measure the stub's
 * queue, not the gateway. Its SSE branch also writes every frame at once and closes, which makes time-to-first-
 * token meaningless. This stub has a thread pool and paces its SSE frames, so both latency and TTFT are the
 * gateway's to lose.
 *
 * <pre>
 *   java scripts/loadtest/StubUpstream.java [--port 19999] [--threads 200] [--frames 20] [--frame-delay-ms 20]
 * </pre>
 */
public final class StubUpstream {

    private static final String JSON_BODY = "{\"id\":\"chatcmpl-load\",\"object\":\"chat.completion\","
            + "\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
            + "\"message\":{\"role\":\"assistant\",\"content\":\"load test reply\"},\"finish_reason\":\"stop\"}],"
            + "\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3,\"total_tokens\":11}}";

    public static void main(String[] args) throws IOException {
        int port = intArg(args, "--port", 19999);
        int threads = intArg(args, "--threads", 200);
        int frames = intArg(args, "--frames", 20);
        int frameDelayMs = intArg(args, "--frame-delay-ms", 20);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        server.setExecutor(pool);

        server.createContext("/v1/chat/completions", exchange -> {
            try {
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                boolean stream = body.contains("\"stream\":true");
                if (stream) {
                    sendStream(exchange, frames, frameDelayMs);
                } else {
                    sendJson(exchange, 200, JSON_BODY);
                }
            } catch (Exception error) {
                try {
                    sendJson(exchange, 500, "{\"error\":\"stub failure\"}");
                } catch (Exception ignored) {
                    // the client is gone
                }
            } finally {
                exchange.close();
            }
        });

        // A health path so the gateway's active probe has something to hit.
        server.createContext("/health", exchange -> {
            try {
                sendJson(exchange, 200, "{\"status\":\"ok\"}");
            } finally {
                exchange.close();
            }
        });

        server.start();
        System.out.println("stub listening on 127.0.0.1:" + port
                + " threads=" + threads + " frames=" + frames + " frameDelay=" + frameDelayMs + "ms");
    }

    private static void sendJson(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json;charset=UTF-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    /**
     * Paced SSE: one frame, one flush, one sleep. The pacing is the point — a stub that dumps all frames at once
     * cannot be used to measure time-to-first-token at the gateway.
     */
    private static void sendStream(HttpExchange exchange, int frames, int frameDelayMs) throws Exception {
        exchange.getResponseHeaders().set("Content-Type", "text/event-stream;charset=UTF-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        exchange.sendResponseHeaders(200, 0);

        try (OutputStream out = exchange.getResponseBody()) {
            write(out, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o-mini\","
                    + "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"\"},"
                    + "\"finish_reason\":null}]}\n\n");
            for (int i = 0; i < frames; i++) {
                Thread.sleep(frameDelayMs);
                write(out, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o-mini\","
                        + "\"choices\":[{\"index\":0,\"delta\":{\"content\":\"x\"},\"finish_reason\":null}]}\n\n");
            }
            write(out, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"model\":\"gpt-4o-mini\","
                    + "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],"
                    + "\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":" + frames + "}}\n\n");
            write(out, "data: [DONE]\n\n");
        }
    }

    private static void write(OutputStream out, String frame) throws IOException {
        out.write(frame.getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static int intArg(String[] args, String name, int fallback) {
        for (int i = 0; i < args.length - 1; i++) {
            if (name.equals(args[i])) {
                try {
                    return Integer.parseInt(args[i + 1]);
                } catch (NumberFormatException ignored) {
                    return fallback;
                }
            }
        }
        return fallback;
    }
}
