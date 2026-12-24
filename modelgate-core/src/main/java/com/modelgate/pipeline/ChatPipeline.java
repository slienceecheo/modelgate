package com.modelgate.pipeline;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.observe.CallRecord;
import com.modelgate.observe.CallRecorder;
import com.modelgate.observe.MetricsRecorder;
import com.modelgate.observe.PricingService;
import com.modelgate.observe.TokenEstimator;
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
import com.modelgate.spi.TokenUsage;
import com.modelgate.spi.UpstreamRequest;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The request path between the wire format and the upstream.
 *
 * <p>Routing, filtering, selection and encoding all happen inside a supplier so every subscriber gets its own
 * attempt; a request is never encoded once and replayed. Selecting an instance also acquires its circuit
 * permit, which is why the outcome of the exchange must be reported back: see {@link OutcomeRecorder}. A probe
 * permit in particular has to be settled either by an outcome or by {@code release}, or that instance's
 * breaker stays half-open until the probe times out — including on the paths where no request is ever sent: an
 * encoding failure and a rate-limit refusal.
 *
 * <p>Observation is a side channel: every metric and call-record call here swallows its own failures, and the
 * call-record queue drops rather than blocks. Nothing on this path may become slower or less reliable because
 * the observability backend is having a bad day.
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
    private final MetricsRecorder metrics;
    private final CallRecorder callRecorder;
    private final PricingService pricing;
    private final com.modelgate.control.SnapshotHolder holder;

    public ChatPipeline(RouteResolver resolver, CandidateSelector selector, AdapterRegistry adapters,
            UpstreamClient upstream, OutcomeRecorder recorder, RateLimitChain rateLimitChain,
            MetricsRecorder metrics, CallRecorder callRecorder, PricingService pricing,
            com.modelgate.control.SnapshotHolder holder) {
        this.resolver = resolver;
        this.selector = selector;
        this.adapters = adapters;
        this.upstream = upstream;
        this.recorder = recorder;
        this.rateLimitChain = rateLimitChain;
        this.metrics = metrics;
        this.callRecorder = callRecorder;
        this.pricing = pricing;
        this.holder = holder;
    }

    /**
     * One attempt and, on a retryable failure, the next one.
     *
     * <p>What may be retried is deliberately narrow. Only a failure that happened <em>before any bytes reached
     * the caller</em>, and only for a fault the upstream owns: a connection failure or a 5xx. A 4xx is the
     * caller's mistake and resending it just repeats the same error; a 429 is the caller's quota, and retrying
     * it is how a rate limiter stops meaning anything. A stream that has already emitted a chunk can never be
     * replayed — the caller has seen the start of an answer.
     *
     * <p>A request that was retried and then succeeded is counted once, as a success. The failed attempt still
     * feeds that instance's breaker and increments `gateway.request.retry`, but it does not become a failure on
     * the request; an error rate that counted gambles the caller never saw would be useless.
     */
    public Mono<CanonicalChatResponse> complete(CanonicalChatRequest request, String affinityKey,
            String apiKeyId, String requestId) {
        return Mono.defer(() -> completeAttempt(request, affinityKey, apiKeyId, requestId, 0,
                new java.util.LinkedHashSet<>()));
    }

    private Mono<CanonicalChatResponse> completeAttempt(CanonicalChatRequest request, String affinityKey,
            String apiKeyId, String requestId, int attemptIndex, java.util.Set<String> tried) {
        return Mono.defer(() -> {
            com.modelgate.route.RoutingPlan plan = resolver.resolve(request.model());
            Selection selection = selectExcluding(plan, affinityKey, tried);
            InstanceView instance = selection.instance();
            tried.add(instance.name());
            Exchange exchange = new Exchange(requestId, apiKeyId, request, instance, selection.adapterType(), false);
            ConfigSnapshot.Tunables tunables = holder.currentTunables();
            int maxAttempts = Math.max(1, tunables.retryMaxAttempts());

            return admit(selection, instance, apiKeyId).then(Mono.defer(() -> {
                Attempt attempt;
                try {
                    attempt = attemptFor(request, selection);
                } catch (RuntimeException error) {
                    recorder.release(instance.name());
                    return Mono.error(error);
                }

                recorder.enter(instance.name());
                long start = System.nanoTime();
                AtomicReference<CanonicalChatResponse> result = new AtomicReference<>();
                AtomicReference<Throwable> terminal = new AtomicReference<>();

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
                        // Anything that escapes the upstream call without being an UpstreamException would be
                        // timed twice — once here and once by the error handler as an unclassified rejection.
                        .onErrorMap(error -> !(error instanceof UpstreamException),
                                error -> new UpstreamException(502, "upstream request failed", error))
                        .doOnNext(response -> {
                            result.set(response);
                            recorder.recordSuccess(instance.name(), System.nanoTime() - start);
                        })
                        .doOnError(error -> {
                            terminal.set(error);
                            recorder.recordFailure(instance.name(), error);
                        })
                        .doFinally(signal -> {
                            recorder.exit(instance.name());
                            if (signal == SignalType.ON_ERROR) {
                                recorder.release(instance.name());
                            }
                        })
                        .flatMap(response -> {
                            // Success: this is the request's outcome, recorded exactly once.
                            TokenUsage usage = TokenEstimator.preferReported(response.usage(), request,
                                    response.content());
                            finish(exchange, true, null, usage, System.nanoTime() - start, null);
                            return Mono.just(response);
                        })
                        .onErrorResume(error -> {
                            boolean canRetryAgain = attemptIndex + 1 < maxAttempts
                                    && tried.size() < plan.candidates().size();
                            if (!canRetryAgain || !RetryPolicy.isRetryable(error)) {
                                finish(exchange, false, error, TokenEstimator.estimate(request, ""),
                                        System.nanoTime() - start, null);
                                return Mono.error(error);
                            }
                            metrics.recordRetry(instance.name());
                            return completeAttempt(request, affinityKey, apiKeyId, requestId,
                                    attemptIndex + 1, tried);
                        });
            }));
        });
    }

    /**
     * {@link CandidateSelector} over the candidates not yet tried. Exhausting the list is a
     * {@link com.modelgate.route.NoAvailableInstanceException}, same as a topology with no live instance.
     */
    private Selection selectExcluding(com.modelgate.route.RoutingPlan plan, String affinityKey,
            java.util.Set<String> exclude) {
        if (exclude.isEmpty()) {
            return selector.select(plan, affinityKey);
        }
        java.util.List<InstanceView> remaining = plan.candidates().stream()
                .filter(candidate -> !exclude.contains(candidate.name()))
                .toList();
        return selector.select(new com.modelgate.route.RoutingPlan(
                plan.adapterType(), remaining, plan.loadBalancer()), affinityKey);
    }

    /**
     * Streaming is deliberately not retried, unlike {@link #complete}.
     *
     * <p>A retry is only safe when the caller has seen nothing yet. A stream that has emitted one chunk has
     * already shown the beginning of an answer; replaying the exchange would either duplicate output or
     * contradict it. Retrying a stream that <em>failed before its first chunk</em> would be safe in principle,
     * but the distinction is invisible from the outside at the point the retry would have to be decided —
     * {@code retryMaxAttempts} therefore applies to the non-streaming path only.
     */
    public Flux<CanonicalStreamChunk> streamChunks(CanonicalChatRequest request, String affinityKey,
            String apiKeyId, String requestId) {
        return Flux.defer(() -> {
            Selection selection = selector.select(resolver.resolve(request.model()), affinityKey);
            InstanceView instance = selection.instance();
            Exchange exchange = new Exchange(requestId, apiKeyId, request, instance, selection.adapterType(), true);

            return admit(selection, instance, apiKeyId).thenMany(Flux.defer(() -> {
                Attempt attempt;
                try {
                    attempt = attemptFor(request, selection);
                } catch (RuntimeException error) {
                    recorder.release(instance.name());
                    return Flux.error(error);
                }

                recorder.enter(instance.name());
                long start = System.nanoTime();
                StringBuilder text = new StringBuilder();
                AtomicReference<TokenUsage> reported = new AtomicReference<>();
                AtomicReference<Long> firstChunkAt = new AtomicReference<>(0L);
                AtomicReference<Throwable> terminal = new AtomicReference<>();

                // The two budgets are read from the snapshot in force at call time, not from a constructor
                // parameter, so a config change takes effect on the next request.
                ConfigSnapshot.Tunables tunables = holder.currentTunables();
                Duration firstTokenBudget = Duration.ofMillis(Math.max(1, tunables.firstTokenTimeoutMs()));
                Duration idleBudget = Duration.ofMillis(Math.max(1, tunables.idleTimeoutMs()));

                return attempt.adapter().decodeStream(upstream.postStream(attempt.wire()))
                        // Two budgets, two phases. `timeout(firstTimeout, nextTimeout)` is the Publisher form:
                        // the first argument fires if the first element has not arrived within its window, the
                        // function returns the signal to use for each gap *after* an element. (The Duration
                        // overload would have been silently wrong: `timeout(Duration, Publisher)` replaces
                        // the stream instead of raising an error.)
                        .timeout(
                                Mono.delay(firstTokenBudget)
                                        .then(Mono.error(new UpstreamTimeoutException(
                                                UpstreamTimeoutException.Phase.FIRST_TOKEN,
                                                firstTokenBudget.toMillis()))),
                                chunk -> Mono.delay(idleBudget)
                                        .then(Mono.error(new UpstreamTimeoutException(
                                                UpstreamTimeoutException.Phase.IDLE,
                                                idleBudget.toMillis()))))
                        .onErrorMap(UpstreamClient::isTransportFailure,
                                error -> new UpstreamException(502, "upstream unreachable", error))
                        // A stream that dies mid-flight (an abrupt close, a decode failure) is an upstream
                        // fault, not a gateway one — and it has to say so with the same type the rest of the
                        // pipeline uses. Anything else leaks out to the error handler as an unclassified
                        // `RuntimeException`, which would be timed a second time there: once by `doFinally`
                        // below (failure) and once by the handler (rejected).
                        .onErrorMap(error -> !(error instanceof UpstreamException),
                                error -> new UpstreamException(502, "upstream stream failed", error))
                        .doOnNext(chunk -> {
                            long now = System.nanoTime();
                            firstChunkAt.compareAndSet(0L, now);
                            if (chunk.delta() != null) {
                                text.append(chunk.delta());
                            }
                            if (chunk.usage() != null) {
                                reported.set(chunk.usage());
                            }
                        })
                        .doOnComplete(() -> recorder.recordSuccess(instance.name(), System.nanoTime() - start))
                        .doOnError(error -> {
                            terminal.set(error);
                            recorder.recordFailure(instance.name(), error);
                        })
                        .doFinally(signal -> {
                            long elapsed = System.nanoTime() - start;
                            if (signal == SignalType.CANCEL) {
                                metrics.recordRequest(instance.service(), instance.name(),
                                        selection.adapterType(), true,
                                        MetricsRecorder.Outcome.CANCELLED, elapsed);
                                metrics.recordClientDisconnect();
                                return;
                            }
                            Long ttft = firstChunkAt.get();
                            if (ttft != null && ttft > 0) {
                                metrics.recordFirstToken(instance.modelName() == null
                                        ? request.model() : instance.modelName(), ttft - start);
                            }
                            TokenUsage usage = TokenEstimator.preferReported(
                                    reported.get(), request, text.toString());
                            finish(exchange, signal == SignalType.ON_COMPLETE, terminal.get(), usage,
                                    elapsed, ttft == null || ttft == 0 ? null : (ttft - start) / 1_000_000);
                            if (signal == SignalType.ON_ERROR) {
                                recorder.release(instance.name());
                            }
                            recorder.exit(instance.name());
                        });
            }));
        });
    }

    /**
     * Write the request metric, the token counters and one call record.
     *
     * <p>A failure row carries the real {@code status} and an {@code error_code}: the plan's failure table
     * distinguishes an upstream 4xx from a 5xx or a decode failure, and a row stamped {@code 200} would tell a
     * consumer the opposite of what happened. The status comes from the terminal exception — an
     * {@link UpstreamException} carries the upstream status (502 for transport/decode failures), anything else
     * is a gateway-side error and maps to 500.
     */
    private void finish(Exchange exchange, boolean complete, Throwable terminal, TokenUsage usage,
            long durationNanos, Long ttftMs) {
        InstanceView instance = exchange.instance();
        String model = instance.modelName() == null ? exchange.request().model() : instance.modelName();
        boolean ok = complete;

        metrics.recordRequest(instance.service(), instance.name(), exchange.adapterType(),
                exchange.stream(),
                ok ? MetricsRecorder.Outcome.SUCCESS : MetricsRecorder.Outcome.FAILURE, durationNanos);

        if (!ok) {
            int status = statusOf(terminal);
            String errorCode = errorCodeOf(terminal);
            callRecorder.record(new CallRecord(exchange.requestId(), exchange.apiKeyId(), model,
                    instance.name(), exchange.adapterType(), exchange.stream(), status,
                    usage.promptTokens(), usage.completionTokens(),
                    BigDecimal.ZERO, pricing.currency(model), ttftMs,
                    durationNanos / 1_000_000, errorCode, Instant.now()));
            return;
        }

        metrics.recordTokens(model, usage.promptTokens(), usage.completionTokens());
        callRecorder.record(new CallRecord(exchange.requestId(), exchange.apiKeyId(), model,
                instance.name(), exchange.adapterType(), exchange.stream(), 200,
                usage.promptTokens(), usage.completionTokens(),
                pricing.cost(model, usage), pricing.currency(model), ttftMs,
                durationNanos / 1_000_000, null, Instant.now()));
    }

    private static int statusOf(Throwable terminal) {
        if (terminal instanceof UpstreamException upstream) {
            return upstream.status();
        }
        return 500;
    }

    private static String errorCodeOf(Throwable terminal) {
        if (terminal instanceof UpstreamTimeoutException timeout) {
            return timeout.phase() == UpstreamTimeoutException.Phase.FIRST_TOKEN
                    ? "upstream_timeout" : "upstream_idle_timeout";
        }
        if (terminal instanceof UpstreamException upstream) {
            int status = upstream.status();
            if (status >= 400 && status < 500) {
                return "upstream_4xx";
            }
            String message = upstream.getMessage();
            if (message != null && message.contains("decode")) {
                return "decode_error";
            }
            return "upstream_error";
        }
        return terminal == null ? "upstream_error" : "internal_error";
    }

    /**
     * Apply the rules that match this instance and caller. A refusal returns an error <em>and</em> hands back
     * the circuit permit that selection already took: nothing was sent, so the permit must not stay held.
     */
    private Mono<RateLimitDecision> admit(Selection selection, InstanceView instance, String apiKeyId) {
        List<RateLimitRule> rules = resolver.rulesFor(instance.name(), apiKeyId);
        if (rules.isEmpty()) {
            return Mono.just(RateLimitDecision.allow(Long.MAX_VALUE));
        }
        return rateLimitChain.check(rules, apiKeyId, instance.name())
                .flatMap(decision -> {
                    if (!decision.allowed()) {
                        recorder.release(instance.name());
                        metrics.recordRateLimited(decision.scope());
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

    /** Per-request facts the observation path needs after the reactive chain has unwound. */
    private record Exchange(String requestId, String apiKeyId, CanonicalChatRequest request,
            InstanceView instance, String adapterType, boolean stream) {
    }
}
