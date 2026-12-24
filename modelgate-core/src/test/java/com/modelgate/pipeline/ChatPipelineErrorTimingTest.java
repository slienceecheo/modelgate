package com.modelgate.pipeline;

import com.modelgate.balance.InFlightTracker;
import com.modelgate.balance.SmoothWeightedRoundRobin;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import com.modelgate.health.HealthRegistry;
import com.modelgate.observe.CallRecorder;
import com.modelgate.observe.MetricsRecorder;
import com.modelgate.observe.PricingService;
import com.modelgate.ratelimit.RateLimitChain;
import com.modelgate.ratelimit.RateLimiterFactory;
import com.modelgate.ratelimit.RateLimiterRegistry;
import com.modelgate.route.CandidateSelector;
import com.modelgate.route.RouteResolver;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.ProtocolAdapter;
import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * An upstream fault must be timed exactly once.
 *
 * <p>The pipeline's {@code doFinally} writes the failure timer for anything that goes wrong after the request
 * reached an upstream. If such an error escapes as a plain {@code RuntimeException} instead of the
 * {@code UpstreamException} the error handler recognises, the handler records it again as a {@code rejected}
 * request — one 502 counted as two errors, and every error rate on the overview inflated. This pins that the
 * pipeline wraps whatever the adapter throws so the handler can tell the two apart.
 */
class ChatPipelineErrorTimingTest {

    private static final ConfigSnapshot.Tunables FAST = new ConfigSnapshot.Tunables(
            30_000, 60_000, 10_000, 20, 0.5, 30_000, 2_000, 5_000, 3, 2);

    private static final SnapshotHolder HOLDER = new SnapshotHolder(new ConfigSnapshot(
            List.of(new ConfigSnapshot.ServiceDef("svc", "failing", "swrr", true)),
            List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://127.0.0.1:1", "m", 1, true, null, Map.of())),
            List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
            FAST));

    private static final CanonicalChatRequest REQUEST = new CanonicalChatRequest("m",
            List.of(new CanonicalChatRequest.Message("user", "hi")),
            true, false, null, null, null, null);

    private static ChatPipeline pipeline(MetricsRecorder metrics, ProtocolAdapter adapter) {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(FAST);
        HealthRegistry health = new HealthRegistry(FAST);
        return new ChatPipeline(
                new RouteResolver(HOLDER),
                new CandidateSelector(circuits, health, List.of(new SmoothWeightedRoundRobin())),
                new AdapterRegistry(List.of(adapter)),
                new UpstreamClient(WebClient.builder().build()),
                new OutcomeRecorder(circuits, health, new InFlightTracker()),
                new RateLimitChain(new RateLimiterRegistry(RateLimiterFactory.forTest(null, false))),
                metrics,
                new CallRecorder(null, metrics),
                PricingService.inMemory(null),
                HOLDER);
    }

    /**
     * The adapter's stream fails mid-flight with a plain {@code RuntimeException} — the shape a dropped
     * upstream connection actually takes. It must arrive as an {@link UpstreamException} (so the error handler
     * knows the pipeline already timed it), and the pipeline must have written exactly one request timer.
     */
    @Test
    void aStreamFailureIsTimedOnceAndArrivesAsAnUpstreamException() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MetricsRecorder metrics = new MetricsRecorder(registry);
        ChatPipeline pipeline = pipeline(metrics, new StreamFailingAdapter());

        StepVerifier.create(pipeline.streamChunks(REQUEST, null, null, null))
                .expectErrorMatches(error -> error instanceof UpstreamException)
                .verify();

        Timer duration = registry.find("gateway.request.duration").tag("outcome", "failure").timer();
        assertNotNull(duration, "the pipeline must have timed the failed stream");
        assertEquals(1, duration.count());

        // No `rejected` timer: that is the error handler's bucket, and this request never got there.
        Timer rejected = registry.find("gateway.request.duration").tag("outcome", "rejected").timer();
        assertEquals(null, rejected, "a pipeline failure must not also be recorded as a rejection");
        assertEquals(0.0, registry.find("gateway.requests").tag("outcome", "rejected")
                .counters().stream().mapToDouble(c -> c.count()).sum(),
                "the outcome counter must show one failure, not a failure plus a rejection");
    }

    @Test
    void aNonStreamFailureIsAlsoWrappedAsAnUpstreamException() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ChatPipeline pipeline = pipeline(new MetricsRecorder(registry), new NonStreamFailingAdapter());

        StepVerifier.create(pipeline.complete(REQUEST, null, null, null))
                .expectErrorMatches(error -> error instanceof UpstreamException)
                .verify();

        // `doFinally` runs after the terminal signal has reached the subscriber, so an assertion that reads
        // the registry immediately can beat it. Give it a moment.
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(2).toNanos();
        Timer failure = registry.find("gateway.request.duration").tag("outcome", "failure").timer();
        while (failure == null && System.nanoTime() < deadline) {
            try {
                Thread.sleep(20);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
            failure = registry.find("gateway.request.duration").tag("outcome", "failure").timer();
        }

        assertNotNull(failure, "the pipeline must have timed the failed request");
        assertEquals(1, failure.count());
        assertEquals(null, registry.find("gateway.request.duration").tag("outcome", "rejected").timer());
    }

    private static final class StreamFailingAdapter implements ProtocolAdapter {

        @Override
        public String type() {
            return "failing";
        }

        @Override
        public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
            return new UpstreamRequest("http://127.0.0.1:1/v1/chat/completions", Map.of(), "{}");
        }

        @Override
        public CanonicalChatResponse decode(UpstreamResponse response) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Flux<CanonicalStreamChunk> decodeStream(Flux<String> payloads) {
            return Flux.error(new IllegalStateException("upstream connection closed mid-stream"));
        }
    }

    private static final class NonStreamFailingAdapter implements ProtocolAdapter {

        @Override
        public String type() {
            return "failing";
        }

        @Override
        public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
            return new UpstreamRequest("http://127.0.0.1:1/v1/chat/completions", Map.of(), "{}");
        }

        @Override
        public CanonicalChatResponse decode(UpstreamResponse response) {
            throw new IllegalStateException("malformed upstream body");
        }

        @Override
        public Flux<CanonicalStreamChunk> decodeStream(Flux<String> payloads) {
            return Flux.empty();
        }
    }
}
