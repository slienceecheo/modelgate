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
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * The two streaming budgets in {@code Tunables} finally do something.
 *
 * <p>Before this they were schema only — a gateway that sent a request to an upstream that never answered
 * would hold the connection open until the client-wide 30s response timeout on the HTTP client (and after
 * the first byte, no budget at all). These tests pin the two phases: {@code firstTokenTimeoutMs} for the
 * silent start, {@code idleTimeoutMs} for a stream that stops talking mid-way.
 *
 * <p>Both a timeout and a 502 must reach the error handler as an {@link UpstreamException}, so they land in
 * the breaker's failure bucket and are not counted as a second `rejected` request.
 */
class ChatPipelineStreamTimeoutTest {

    private static final long FIRST_TOKEN_MS = 120;
    private static final long IDLE_MS = 120;

    private static final ConfigSnapshot.Tunables TIGHT = new ConfigSnapshot.Tunables(
            FIRST_TOKEN_MS, IDLE_MS, 10_000, 20, 0.5, 30_000, 2_000, 5_000, 3, 2);

    private static final SnapshotHolder HOLDER = new SnapshotHolder(new ConfigSnapshot(
            List.of(new ConfigSnapshot.ServiceDef("svc", "slow", "swrr", true)),
            List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://127.0.0.1:1", "m", 1, true, null, Map.of())),
            List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
            TIGHT));

    private static final CanonicalChatRequest REQUEST = new CanonicalChatRequest("m",
            List.of(new CanonicalChatRequest.Message("user", "hi")),
            true, false, null, null, null, null);

    private static ChatPipeline pipeline(SimpleMeterRegistry registry, ProtocolAdapter adapter) {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(TIGHT);
        HealthRegistry health = new HealthRegistry(TIGHT);
        MetricsRecorder metrics = new MetricsRecorder(registry);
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
     * A stream whose upstream never sends a chunk must fail with the FIRST_TOKEN phase after the configured
     * budget — not hang, and not wait for the client-wide 30 s response timeout.
     */
    @Test
    void aStreamThatNeverSendsAChunkTimesOutWithTheFirstTokenPhase() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ChatPipeline pipeline = pipeline(registry, new SilentAdapter());

        StepVerifier.create(pipeline.streamChunks(REQUEST, null, null, null))
                .expectErrorMatches(error -> error instanceof UpstreamTimeoutException timeout
                        && timeout.phase() == UpstreamTimeoutException.Phase.FIRST_TOKEN)
                .verify(Duration.ofSeconds(5));

        // An upstream that goes silent is an upstream fault: the breaker must have seen a failure, and the
        // request must be timed exactly once as a failure (not twice, once failure + once rejected).
        awaitFailureCounter(registry, 1);
        assertEquals(1, registry.find("gateway.requests").tag("outcome", "failure").counter().count());
    }

    /**
     * A stream that starts talking and then stops must fail with the IDLE phase — and the first chunk must
     * still have arrived (the timeout is between chunks, not before the first one).
     */
    @Test
    void aStreamThatStopsTalkingTimesOutWithTheIdlePhase() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ChatPipeline pipeline = pipeline(registry, new OneChunkThenSilentAdapter());

        StepVerifier.create(pipeline.streamChunks(REQUEST, null, null, null))
                .expectNextCount(1)
                .expectErrorMatches(error -> error instanceof UpstreamTimeoutException timeout
                        && timeout.phase() == UpstreamTimeoutException.Phase.IDLE)
                .verify(Duration.ofSeconds(5));

        awaitFailureCounter(registry, 1);
        assertEquals(1, registry.find("gateway.requests").tag("outcome", "failure").counter().count());
    }

    /** A stream that keeps talking must not be killed by either budget. */
    @Test
    void aHealthyStreamSucceedsUnderTheSameBudgets() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ChatPipeline pipeline = pipeline(registry, new HealthyAdapter());

        StepVerifier.create(pipeline.streamChunks(REQUEST, null, null, null))
                .expectNextCount(2)
                .verifyComplete();

        assertEquals(1, registry.find("gateway.requests").tag("outcome", "success").counter().count());
        assertEquals(0, registry.find("gateway.requests").tag("outcome", "failure").counters().size());
    }

    /** The timeout must be distinguishable from a transport failure by type, not by message text. */
    @Test
    void aTimeoutIsAnUpstreamExceptionSoTheErrorHandlerSeesOneKindOfFailure() {
        UpstreamTimeoutException timeout = new UpstreamTimeoutException(
                UpstreamTimeoutException.Phase.FIRST_TOKEN, 100);
        org.junit.jupiter.api.Assertions.assertTrue(timeout instanceof UpstreamException);
        assertNotEquals(0, timeout.status());
        assertEquals(504, timeout.status());
        assertEquals(100, timeout.budgetMs());
    }

    private static CanonicalStreamChunk chunk(String text) {
        return new CanonicalStreamChunk("c1", "m", "assistant", text, null, null);
    }

    /**
     * The pipeline's {@code doFinally} runs after the terminal signal has reached the subscriber, so reading
     * the meter immediately after {@code verify()} can beat it. Poll for the counter instead of sleeping.
     */
    private static void awaitFailureCounter(SimpleMeterRegistry registry, int expected) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            var counter = registry.find("gateway.requests").tag("outcome", "failure").counter();
            if (counter != null && counter.count() >= expected) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** Sends nothing at all — the first token never arrives. */
    private static final class SilentAdapter implements ProtocolAdapter {

        @Override
        public String type() {
            return "slow";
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
            return Flux.never();
        }
    }

    /** One chunk, then nothing — the stream goes idle mid-way. */
    private static final class OneChunkThenSilentAdapter implements ProtocolAdapter {

        @Override
        public String type() {
            return "slow";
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
            return Flux.concat(Flux.just(chunk("hi")), Flux.never());
        }
    }

    /** Two chunks, then completion — a stream that stays within both budgets. */
    private static final class HealthyAdapter implements ProtocolAdapter {

        @Override
        public String type() {
            return "slow";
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
            return Flux.just(chunk("a"), chunk("b"));
        }
    }
}
