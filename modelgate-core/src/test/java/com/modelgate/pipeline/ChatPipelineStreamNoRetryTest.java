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
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Streaming never retries, no matter how many attempts the tunables allow.
 *
 * <p>The reason is not an omission: once a single chunk has reached the caller, replaying the exchange would
 * duplicate or contradict an answer already in flight. {@code retryMaxAttempts} applies to the non-streaming
 * path, and this pins that the streaming path really does not use it.
 */
class ChatPipelineStreamNoRetryTest {

    private static final ConfigSnapshot.Tunables RETRYING = new ConfigSnapshot.Tunables(
            30_000, 60_000, 10_000, 20, 0.5, 30_000, 2_000, 5_000, 3, /** retryMaxAttempts **/ 5);

    private static final SnapshotHolder HOLDER = new SnapshotHolder(new ConfigSnapshot(
            List.of(new ConfigSnapshot.ServiceDef("svc", "flaky", "swrr", true)),
            List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://127.0.0.1:1", "m", 1, true, null, Map.of()),
                    new ConfigSnapshot.InstanceDef("b", "svc", "http://127.0.0.1:2", "m", 1, true, null, Map.of())),
            List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
            RETRYING));

    private static final CanonicalChatRequest STREAMING = new CanonicalChatRequest("m",
            List.of(new CanonicalChatRequest.Message("user", "hi")),
            true, false, null, null, null, null);

    @Test
    void aFailingStreamIsAttemptedExactlyOnceEvenForNonStreamingRetries() {
        AtomicInteger encodings = new AtomicInteger();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MetricsRecorder metrics = new MetricsRecorder(registry);
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(RETRYING);
        HealthRegistry health = new HealthRegistry(RETRYING);

        ProtocolAdapter alwaysFails = new ProtocolAdapter() {
            @Override
            public String type() {
                return "flaky";
            }

            @Override
            public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
                encodings.incrementAndGet();
                return new UpstreamRequest("http://127.0.0.1:1/v1/chat/completions", Map.of(), "{}");
            }

            @Override
            public CanonicalChatResponse decode(UpstreamResponse response) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Flux<CanonicalStreamChunk> decodeStream(Flux<String> payloads) {
                return Flux.error(new UpstreamException(503, "upstream busy"));
            }
        };

        ChatPipeline pipeline = new ChatPipeline(
                new RouteResolver(HOLDER),
                new CandidateSelector(circuits, health, List.of(new SmoothWeightedRoundRobin())),
                new AdapterRegistry(List.of(alwaysFails)),
                new UpstreamClient(WebClient.builder().build()),
                new OutcomeRecorder(circuits, health, new InFlightTracker()),
                new RateLimitChain(new RateLimiterRegistry(RateLimiterFactory.forTest(null, false))),
                metrics,
                new CallRecorder(null, metrics),
                PricingService.inMemory(null),
                HOLDER);

        StepVerifier.create(pipeline.streamChunks(STREAMING, null, null, null))
                .expectError(UpstreamException.class)
                .verify();

        assertEquals(1, encodings.get(),
                "a streaming request must be attempted exactly once, even with retryMaxAttempts=5");
        assertEquals(0.0, registry.find("gateway.request.retry").counters().stream()
                .mapToDouble(counter -> counter.count()).sum(),
                "the retry counter must stay at zero for streaming");
    }
}
