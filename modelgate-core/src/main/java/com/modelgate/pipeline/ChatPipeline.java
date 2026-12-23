package com.modelgate.pipeline;

import com.modelgate.route.RouteResolver;
import com.modelgate.route.RoutingPlan;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.ProtocolAdapter;
import com.modelgate.spi.UpstreamRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * The request path between the wire format and the upstream. Routing and encoding happen in a supplier so
 * every subscriber gets its own attempt; a request is never encoded once and replayed.
 *
 * <p>Instance selection is deliberately trivial here — the first candidate — because the policies that pick
 * between candidates (weights, circuit state, health) arrive with the load balancer. Keeping the seam explicit
 * means that change is one method, not a rewrite.
 */
@Component
public class ChatPipeline {

    private final RouteResolver resolver;
    private final AdapterRegistry adapters;
    private final UpstreamClient upstream;

    public ChatPipeline(RouteResolver resolver, AdapterRegistry adapters, UpstreamClient upstream) {
        this.resolver = resolver;
        this.adapters = adapters;
        this.upstream = upstream;
    }

    public Mono<CanonicalChatResponse> complete(CanonicalChatRequest request) {
        return Mono.defer(() -> {
            Attempt attempt = prepare(request);
            return upstream.post(attempt.wire())
                    .flatMap(response -> {
                        if (response.status() < 200 || response.status() >= 300) {
                            return Mono.error(new UpstreamException(response.status(), response.body()));
                        }
                        return Mono.fromCallable(() -> attempt.adapter().decode(response))
                                .onErrorMap(e -> !(e instanceof UpstreamException),
                                        e -> new UpstreamException(502, "cannot decode upstream response", e));
                    })
                    .onErrorMap(UpstreamClient::isTransportFailure,
                            e -> new UpstreamException(502, "upstream unreachable", e));
        });
    }

    public Flux<CanonicalStreamChunk> streamChunks(CanonicalChatRequest request) {
        return Flux.defer(() -> {
            Attempt attempt = prepare(request);
            return attempt.adapter().decodeStream(upstream.postStream(attempt.wire()))
                    .onErrorMap(UpstreamClient::isTransportFailure,
                            e -> new UpstreamException(502, "upstream unreachable", e));
        });
    }

    private Attempt prepare(CanonicalChatRequest request) {
        RoutingPlan plan = resolver.resolve(request.model());
        ProtocolAdapter adapter = adapters.byType(plan.adapterType());
        InstanceView instance = plan.candidates().get(0);
        UpstreamRequest wire = adapter.encode(request, instance);
        return new Attempt(adapter, wire);
    }

    private record Attempt(ProtocolAdapter adapter, UpstreamRequest wire) {
    }
}
