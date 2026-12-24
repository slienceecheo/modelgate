package com.modelgate.perf;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.access.OpenAiWire;
import com.modelgate.adapters.openai.OpenAiAdapter;
import com.modelgate.observe.MetricsRecorder;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

/**
 * Where does the per-request time go? Not a benchmark suite — a printout, run by a human, to answer one
 * question: the gateway adds ~17 ms at the median on loopback, and this splits that into the pieces the
 * gateway itself owns (JSON in, JSON out, encode, decode, meters) so the remainder can be attributed to the
 * extra HTTP hop.
 *
 * <p>The class name does not end in {@code Test} on purpose: Surefire skips it, so it never runs in the gate.
 * Run it directly:
 * {@code .\scripts\mvn.ps1 -pl modelgate-boot -am test -Dtest=PerRequestCostProbe -Dsurefire.failIfNoSpecifiedTests=false}
 *
 * <p>Numbers are nanoseconds per operation: 20k warm-up, then 200k iterations. Indicative, not a contract.
 */
class PerRequestCostProbe {

    private static final int WARMUP = 20_000;
    private static final int ITERATIONS = 200_000;

    private static final String REQUEST_BODY = "{\"model\":\"gpt-4o-mini\","
            + "\"messages\":[{\"role\":\"user\",\"content\":\"hello there, how are you today?\"}],"
            + "\"temperature\":0.7,\"max_tokens\":256}";

    private static final String UPSTREAM_BODY = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\","
            + "\"created\":1700000000,\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
            + "\"message\":{\"role\":\"assistant\",\"content\":\"I am fine, thank you for asking.\"},"
            + "\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":9,\"completion_tokens\":8,"
            + "\"total_tokens\":17}}";

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiWire wire = new OpenAiWire(mapper);
    private final OpenAiAdapter adapter = new OpenAiAdapter(mapper);
    private final InstanceView instance = new InstanceView(
            "i-1", "svc", "http://127.0.0.1:19999", "gpt-4o-mini", 1, true, Map.of());

    @Test
    void printWhereThePerRequestMicrosecondsGo() throws Exception {
        System.out.println();
        System.out.println("=== per-request cost probe (ns/op, " + ITERATIONS + " iterations) ===");

        long parseNs = time(() -> {
            try {
                wire.parseRequest(mapper.readTree(REQUEST_BODY));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        report("inbound: readTree + parseRequest", parseNs);

        long readTreeNs = time(() -> {
            try {
                mapper.readTree(REQUEST_BODY);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        report("  of which readTree alone", readTreeNs);

        CanonicalChatRequest request = wire.parseRequest(mapper.readTree(REQUEST_BODY));
        long encodeNs = time(() -> adapterEncode(request));
        report("encode: canonical -> upstream JSON", encodeNs);

        long decodeNs = time(() -> {
            try {
                adapter.decode(new UpstreamResponse(200, UPSTREAM_BODY));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        report("outbound: readTree + adapter.decode", decodeNs);

        CanonicalChatResponse canonical = adapter.decode(new UpstreamResponse(200, UPSTREAM_BODY));
        long formatNs = time(() -> {
            ObjectNode node = wire.formatResponse(canonical);
            node.toString();
        });
        report("outbound: formatResponse + toString", formatNs);

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MetricsRecorder metrics = new MetricsRecorder(registry);
        long meterNs = time(() -> metrics.recordRequest("svc", "i-1", "openai", false,
                MetricsRecorder.Outcome.SUCCESS, 1_000_000L));
        report("meters: recordRequest (3 meters)", meterNs);

        long total = parseNs + encodeNs + decodeNs + formatNs + meterNs;
        System.out.printf("  %-46s %8.3f ms%n", "---- gateway-owned subtotal", total / 1_000_000.0);
        System.out.println("  the measured p50 delta was ~17 ms; the remainder is the extra HTTP hop,");
        System.out.println("  WebClient, and Netty on both sides");
        System.out.println();

        org.junit.jupiter.api.Assertions.assertEquals("gpt-4o-mini", request.model());
        org.junit.jupiter.api.Assertions.assertEquals(1, request.messages().size());
    }

    private void adapterEncode(CanonicalChatRequest request) {
        UpstreamRequest wireRequest = adapter.encode(request, instance);
        if (wireRequest.jsonBody() == null || wireRequest.jsonBody().isEmpty()) {
            throw new IllegalStateException("encode produced no body");
        }
    }

    private static void report(String label, long nanos) {
        System.out.printf("  %-46s %8.2f us%n", label, nanos / 1_000.0);
    }

    private static long time(Runnable action) {
        for (int i = 0; i < WARMUP; i++) {
            action.run();
        }
        long start = System.nanoTime();
        for (int i = 0; i < ITERATIONS; i++) {
            action.run();
        }
        return (System.nanoTime() - start) / ITERATIONS;
    }
}
