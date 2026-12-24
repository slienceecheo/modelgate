package com.modelgate.pipeline;

import com.modelgate.balance.InFlightTracker;
import com.modelgate.balance.SmoothWeightedRoundRobin;
import com.modelgate.circuit.CircuitState;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.health.HealthRegistry;
import com.modelgate.route.CandidateSelector;
import com.modelgate.route.RouteResolver;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.ProtocolAdapter;
import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The permit is taken when an endpoint is selected, before the request is even encoded. If the request dies
 * before any I/O — an adapter that cannot encode, a missing adapter — that permit has to come back, or the
 * instance is locked out of its half-open probe for the whole probe timeout.
 */
class ChatPipelinePermitLeakTest {

    private static final ConfigSnapshot.Tunables FAST = new ConfigSnapshot.Tunables(
            30_000, 60_000, 1_000, 20, 0.5, 200, 60_000, 5_000, 3, 2);

    private static final SnapshotHolder HOLDER = new SnapshotHolder(new ConfigSnapshot(
            List.of(new ConfigSnapshot.ServiceDef("svc", "exploding", "swrr", true)),
            List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, true, null, Map.of())),
            List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
            FAST));

    private static CircuitBreakerRegistry trippedBreaker() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(FAST);
        for (int i = 0; i < 30; i++) {
            circuits.forInstance("a").tryAcquire();
            circuits.forInstance("a").onFailure(new RuntimeException("boom"));
        }
        return circuits;
    }

    @Test
    void anEncodeFailureGivesTheProbePermitBack() throws Exception {
        CircuitBreakerRegistry circuits = trippedBreaker();
        HealthRegistry health = new HealthRegistry(FAST);

        ChatPipeline pipeline = new ChatPipeline(
                new RouteResolver(HOLDER),
                new CandidateSelector(circuits, health, List.of(new SmoothWeightedRoundRobin())),
                new AdapterRegistry(List.of(new ThrowingAdapter())),
                new UpstreamClient(WebClient.builder().build()),
                new OutcomeRecorder(circuits, health, new InFlightTracker()),
                new com.modelgate.ratelimit.RateLimitChain(
                        new com.modelgate.ratelimit.RateLimiterRegistry(
                                com.modelgate.ratelimit.RateLimiterFactory.forTest(null, false))),
                new com.modelgate.observe.MetricsRecorder(new io.micrometer.core.instrument.simple.SimpleMeterRegistry()),
                new com.modelgate.observe.CallRecorder(null, new com.modelgate.observe.MetricsRecorder(
                        new io.micrometer.core.instrument.simple.SimpleMeterRegistry())),
                com.modelgate.observe.PricingService.inMemory(null),
                HOLDER);

        Thread.sleep(300);
        CanonicalChatRequest request = new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, null, null, null, null);

        pipeline.complete(request, null, null, null).onErrorComplete().block();

        // If the permit had leaked, this breaker would still be HALF_OPEN with probeInFlight=true and the
        // next tryAcquire would be refused until the 60s probe timeout.
        assertTrue(circuits.forInstance("a").tryAcquire(),
                "the probe permit must be released when encoding fails");
        assertTrue(circuits.forInstance("a").snapshot().state() == CircuitState.HALF_OPEN);
    }

    private static final class ThrowingAdapter implements ProtocolAdapter {

        @Override
        public String type() {
            return "exploding";
        }

        @Override
        public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
            throw new IllegalStateException("cannot encode");
        }

        @Override
        public CanonicalChatResponse decode(UpstreamResponse response) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Flux<CanonicalStreamChunk> decodeStream(Flux<String> payloads) {
            throw new UnsupportedOperationException();
        }
    }
}
