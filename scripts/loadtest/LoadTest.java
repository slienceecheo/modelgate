import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A load generator for the gateway, small enough to read.
 *
 * <p>Two modes, because they measure different things. Default mode sends {@code --requests} requests across
 * {@code --concurrency} workers and reports the distribution of the full round trip. {@code --sse} instead holds
 * every connection open for {@code --duration} seconds and reports how many streams were admitted and the time to
 * first token — the number that matters for a streaming gateway.
 *
 * <p>A stream counts as served only when it yields at least one SSE frame <em>and</em> reaches its
 * {@code data: [DONE]} terminator, so a gateway that truncates after the first chunk shows up as errors rather
 * than as a perfect success rate.
 *
 * <pre>
 *   java scripts/loadtest/LoadTest.java --url http://127.0.0.1:18080/v1/chat/completions \
 *        --requests 1000 --concurrency 50
 *   java scripts/loadtest/LoadTest.java --url ... --sse --concurrency 100 --duration 20
 * </pre>
 */
public final class LoadTest {

    public static void main(String[] args) throws Exception {
        String url = textArg(args, "--url", null);
        if (url == null) {
            System.err.println("usage: LoadTest.java --url <url> [--requests N] [--concurrency N] [--sse] [--duration S]");
            System.exit(2);
        }
        int requests = intArg(args, "--requests", 200);
        int concurrency = intArg(args, "--concurrency", 10);
        boolean sse = has(args, "--sse");
        int durationSeconds = intArg(args, "--duration", 20);
        String body = textArg(args, "--body",
                "{\"model\":\"gpt-4o-mini\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]"
                        + (sse ? ",\"stream\":true}" : "}"));

        HttpClient client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        if (sse) {
            runStreaming(client, url, body, concurrency, durationSeconds);
        } else {
            runFixed(client, url, body, requests, concurrency);
        }
    }

    /** Fixed request count: the distribution of complete round trips. */
    private static void runFixed(HttpClient client, String url, String body, int requests, int concurrency)
            throws Exception {
        List<Long> latencies = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicLong elapsed = new AtomicLong();

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(requests);

        long began = System.nanoTime();
        for (int i = 0; i < requests; i++) {
            pool.submit(() -> {
                try {
                    start.await();
                    long t0 = System.nanoTime();
                    HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(body))
                            .build();
                    HttpResponse<String> response = client.send(request,
                            HttpResponse.BodyHandlers.ofString());
                    long ms = (System.nanoTime() - t0) / 1_000_000;
                    if (response.statusCode() >= 200 && response.statusCode() < 300) {
                        ok.incrementAndGet();
                        latencies.add(ms);
                    } else {
                        errors.incrementAndGet();
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        done.await();
        elapsed.set(System.nanoTime() - began);
        pool.shutdownNow();

        report("fixed", requests, ok.get(), errors.get(), elapsed.get(), latencies, -1);
    }

    /**
     * Streaming: hold {@code concurrency} streams for {@code duration} seconds. Each worker reports the time to
     * the first SSE frame and then drains the rest, so the number of fully-served streams is the sustainable
     * concurrency.
     */
    private static void runStreaming(HttpClient client, String url, String body, int concurrency, int duration)
            throws Exception {
        List<Long> ttfts = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger ok = new AtomicInteger();
        AtomicInteger errors = new AtomicInteger();
        AtomicLong elapsed = new AtomicLong();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(duration);

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(concurrency);

        long began = System.nanoTime();
        for (int i = 0; i < concurrency; i++) {
            pool.submit(() -> {
                try {
                    start.await();
                    while (System.nanoTime() < deadline) {
                        long t0 = System.nanoTime();
                        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(body))
                                .build();
                        HttpResponse<java.util.stream.Stream<String>> response = client.send(request,
                                HttpResponse.BodyHandlers.ofLines());
                        if (response.statusCode() < 200 || response.statusCode() >= 300) {
                            errors.incrementAndGet();
                            continue;
                        }
                        long firstFrameAt = 0;
                        boolean sawDone = false;
                        try (var lines = response.body()) {
                            var iterator = lines.iterator();
                            // Read every line to the end, including after [DONE]: a stream closed early does not
                            // return its connection to the pool, so breaking here would make every request open a
                            // new socket and burn through the ephemeral range within a minute of load.
                            while (iterator.hasNext()) {
                                String line = iterator.next();
                                if (firstFrameAt == 0 && line.startsWith("data:")) {
                                    firstFrameAt = System.nanoTime();
                                }
                                if (line.contains("[DONE]")) {
                                    sawDone = true;
                                }
                            }
                        }
                        // A stream is served only if it produced a frame *and* reached its terminator. Counting a
                        // truncated stream as ok would let a gateway that dies after the first chunk report a
                        // perfect success rate, which is the opposite of what this tool is for.
                        if (firstFrameAt > 0 && sawDone) {
                            ttfts.add((firstFrameAt - t0) / 1_000_000);
                            ok.incrementAndGet();
                        } else {
                            errors.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        done.await();
        elapsed.set(System.nanoTime() - began);
        pool.shutdownNow();

        long totalStreams = (long) ok.get() + errors.get();
        report("streaming", Math.max(0, totalStreams), ok.get(), errors.get(), elapsed.get(), ttfts,
                concurrency);
    }

    private static void report(String mode, long total, int ok, int errors, long elapsedNanos,
            List<Long> samples, int concurrency) {
        List<Long> sorted;
        synchronized (samples) {
            sorted = new ArrayList<>(samples);
        }
        Collections.sort(sorted);

        double seconds = Math.max(0.001, elapsedNanos / 1_000_000_000.0);
        System.out.println("{");
        System.out.println("  \"mode\": \"" + mode + "\",");
        if (concurrency > 0) {
            System.out.println("  \"concurrency\": " + concurrency + ",");
        }
        System.out.println("  \"total\": " + total + ",");
        System.out.println("  \"ok\": " + ok + ",");
        System.out.println("  \"errors\": " + errors + ",");
        System.out.printf("  \"errorRate\": %.4f,%n", total == 0 ? 0.0 : (double) errors / total);
        System.out.printf("  \"elapsedSeconds\": %.2f,%n", seconds);
        System.out.printf("  \"throughputPerSecond\": %.1f,%n", ok / seconds);
        System.out.printf("  \"p50Ms\": %.1f,%n", percentile(sorted, 0.50));
        System.out.printf("  \"p95Ms\": %.1f,%n", percentile(sorted, 0.95));
        System.out.printf("  \"p99Ms\": %.1f%n", percentile(sorted, 0.99));
        System.out.println("}");
    }

    private static double percentile(List<Long> sorted, double percentile) {
        if (sorted.isEmpty()) {
            return 0.0;
        }
        int index = (int) Math.ceil(percentile * sorted.size()) - 1;
        index = Math.max(0, Math.min(sorted.size() - 1, index));
        return sorted.get(index);
    }

    private static boolean has(String[] args, String name) {
        for (String arg : args) {
            if (name.equals(arg)) {
                return true;
            }
        }
        return false;
    }

    private static String textArg(String[] args, String name, String fallback) {
        for (int i = 0; i < args.length - 1; i++) {
            if (name.equals(args[i])) {
                return args[i + 1];
            }
        }
        return fallback;
    }

    private static int intArg(String[] args, String name, int fallback) {
        String value = textArg(args, name, null);
        if (value == null) {
            return fallback;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
