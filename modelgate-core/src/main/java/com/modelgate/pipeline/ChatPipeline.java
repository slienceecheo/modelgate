package com.modelgate.pipeline;

import com.modelgate.ratelimit.RateLimitChain;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.route.CandidateSelector;
import com.modelgate.route.RouteResolver;
import com.modelgate.route.Selection;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.ProtocolAdapter;
import com.modelgate.spi.UpstreamRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.util.List;

/**
 * The request path between the wire format and the upstream.
 *
 * <p>Routing, filtering, selection and encoding all happen inside a supplier so every subscriber gets its own
 * attempt; a request is never encoded once and replayed. Selecting an instance also acquires its circuit
 * permit, which is why the outcome of the exchange must be reported back: see {@link OutcomeRecorder}. A probe
 * permit in particular has to be settled either by an outcome or by {@code release}, or that instance's
 * breaker stays half-open until the probe times out — including on the two paths where no request is ever sent:
 * an encoding failure, and a rate-limit refusal. Both sit <em>after</em> selection, because the instance name
 * needed by the instance-scoped rules is only known once an instance has been picked.
 */
@Component
public class ChatPipeline {

    public static final String AFFINITY_HEADER = "X-Affinity-Key";
    public static final String API_KEY_HEADER = "X-Api-Key";

    private final RouteResolver resolver;
    private final CandidateSelector selector;
    private final AdapterRegistry adapters;
    private final UpstreamClient upstream;
    private final OutcomeRecorder recorder;
    private final RateLimitChain rateLimitChain;

    public ChatPipeline(RouteResolver resolver, CandidateSelector selector, AdapterRegistry adapters,
            UpstreamClient upstream, OutcomeRecorder recorder, RateLimitChain rateLimitChain) {
        this.resolver = resolver;
        this.selector = selector;
        this.adapters = adapters;
        this.upstream = upstream;
        this.recorder = recorder;
        this.rateLimitChain = rateLimitChain;
    }

    public Mono<CanonicalChatResponse> complete(CanonicalChatRequest request, String affinityKey,
            String apiKeyId) {
        return Mono.defer(() -> {
            Selection selection = selector.select(resolver.resolve(request.model()), affinityKey);
            InstanceView instance = selection.instance();

            return admit(request, selection, instance, apiKeyId).then(Mono.defer(() -> {
                Attempt attempt;
                try {
                    attempt = attemptFor(request, selection);
                } catch (RuntimeException error) {
                    recorder.release(instance.name());
                    return Mono.error(error);
                }

                recorder.enter(instance.name());
                long start = System.nanoTime();
                return upstream.post(attempt.wire())
                        .flatMap(response -> {
                            if (response.status() < 200 || response.status() >= 300) {
                                return Mono.error(new UpstreamException(response.status(), response.body()));
                            }
                            return Mono.fromCallable(() -> attempt.adapter().decode(response))
                                    .onErrorMap(error -> !(error instanceof UpstreamException),
                                            error -> new UpstreamException(502,
                                                    "cannot decode upstream response", error));
                        })
                        .onErrorMap(UpstreamClient::isTransportFailure,
                                error -> new UpstreamException(502, "upstream unreachable", error))
                        .doOnNext(response -> recorder.recordSuccess(instance.name(),
                                System.nanoTime() - start))
                        .doOnError(error -> recorder.recordFailure(instance.name(), error))
                        .doFinally(signal -> {
                            if (signal == SignalType.CANCEL || signal == SignalType.ON_ERROR) {
                                recorder.release(instance.name());
                            }
                            recorder.exit(instance.name());
                        });
            }));
        });
    }

    public Flux<CanonicalStreamChunk> streamChunks(CanonicalChatRequest request, String affinityKey,
            String apiKeyId) {
        return Flux.defer(() -> {
            Selection selection = selector.select(resolver.resolve(request.model()), affinityKey);
            InstanceView instance = selection.instance();

            return admit(request, selection, instance, apiKeyId).thenMany(Flux.defer(() -> {
                Attempt attempt;
                try {
                    attempt = attemptFor(request, selection);
                } catch (RuntimeException error) {
                    recorder.release(instance.name());
                    return Flux.error(error);
                }

                recorder.enter(instance.name());
                long start = System.nanoTime();
                return attempt.adapter().decodeStream(upstream.postStream(attempt.wire()))
                        .onErrorMap(UpstreamClient::isTransportFailure,
                                error -> new UpstreamException(502, "upstream unreachable", error))
                        .doOnComplete(() -> recorder.recordSuccess(instance.name(),
                                System.nanoTime() - start))
                        .doOnError(error -> recorder.recordFailure(instance.name(), error))
                        .doFinally(signal -> {
                            if (signal == SignalType.CANCEL || signal == SignalType.ON_ERROR) {
                                recorder.release(instance.name());
                            }
                            recorder.exit(instance.name());
                        });
            }));
        });
    }

    /**
     * Apply the rules that match this instance and caller. A refusal returns an error <em>and</em> hands back
     * the circuit permit that selection already took: nothing was sent, so the permit must not stay held.
     */
    private Mono<RateLimitDecision> admit(CanonicalChatRequest request, Selection selection,
            InstanceView instance, String apiKeyId) {
        List<RateLimitRule> rules = resolver.rulesFor(instance.name(), apiKeyId);
        if (rules.isEmpty()) {
            return Mono.just(RateLimitDecision.allow(Long.MAX_VALUE));
        }
        return rateLimitChain.check(rules, apiKeyId, instance.name())
                .flatMap(decision -> {
                    if (!decision.allowed()) {
                        recorder.release(instance.name());
                        return Mono.error(new RateLimitExceededException(
                                decision.retryAfter(), instance.name(),
                                decision.scope(), decision.limit()));
                    }
                    return Mono.just(decision);
                });
    }

    private Attempt attemptFor(CanonicalChatRequest request, Selection selection) {
        ProtocolAdapter adapter = adapters.byType(selection.adapterType());
        return new Attempt(adapter, adapter.encode(request, selection.instance()));
    }

    private record Attempt(ProtocolAdapter adapter, UpstreamRequest wire) {
    }
}
