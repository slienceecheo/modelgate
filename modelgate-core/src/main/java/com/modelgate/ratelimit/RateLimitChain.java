package com.modelgate.ratelimit;

import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Applies the rules that match one request, in a fixed order: api-key scoped first, then instance scoped.
 *
 * <p>Order matters for what a refusal costs. An api-key rule is the caller's whole allowance; an instance
 * rule protects one upstream. Charging the outer quota first means a request rejected by an instance rule has
 * still consumed the caller's api-key budget. The alternative — buffering charges and rolling them back on a
 * later refusal — needs a compensating write per refusal and can race with concurrent requests sharing the
 * key. The plan's explicit trade-off is "no rollback": a rejected request may cost the caller quota. It errs
 * toward fewer requests reaching upstream, which is the direction a limiter is supposed to err.
 *
 * <p>Asynchronous because the Redis-backed limiters are: the chain returns a Mono and never blocks the caller's
 * thread. Each rule is evaluated on the bounded-elastic scheduler rather than the subscribing thread, because
 * the Redis limiters do a blocking round trip inside {@code tryAcquire}; running them inline would park a Netty
 * event loop for the duration of a network call. Local limiters pay one scheduler hop for that, which is a
 * cheap price for not having the alternative be a stalled event loop.
 */
@Component
public class RateLimitChain {

    private final RateLimiterRegistry registry;

    public RateLimitChain(RateLimiterRegistry registry) {
        this.registry = registry;
    }

    public Mono<RateLimitDecision> check(List<RateLimitRule> rules, String apiKeyId, String instanceName) {
        List<RateLimitRule> matching = new ArrayList<>();
        if (rules != null) {
            for (RateLimitRule rule : rules) {
                if (rule.matchesApiKey(apiKeyId) || rule.matchesInstance(instanceName)) {
                    matching.add(rule);
                }
            }
        }
        // api_key rules first, otherwise preserve configuration order.
        matching.sort((a, b) -> Boolean.compare(
                !RateLimitRule.SCOPE_API_KEY.equals(a.scope()),
                !RateLimitRule.SCOPE_API_KEY.equals(b.scope())));

        if (matching.isEmpty()) {
            return Mono.just(RateLimitDecision.allow(Long.MAX_VALUE));
        }

        RateLimitContext context = RateLimitContext.at(apiKeyId, instanceName, System.currentTimeMillis());
        return evaluate(matching, context, 0, Long.MAX_VALUE, Duration.ZERO);
    }

    private Mono<RateLimitDecision> evaluate(List<RateLimitRule> rules, RateLimitContext context,
            int index, long tightestRemaining, Duration tightestRetryAfter) {
        if (index >= rules.size()) {
            return Mono.just(RateLimitDecision.allow(tightestRemaining));
        }

        RateLimitRule rule = rules.get(index);
        RateLimiter limiter = registry.forRule(rule);

        return Mono.fromCallable(() -> limiter.tryAcquire(context, rule))
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .flatMap(decision -> {
                    if (!decision.allowed()) {
                        // No rollback: everything already charged stays charged.
                        return Mono.just(RateLimitDecision.reject(decision.retryAfter()));
                    }
                    long remaining = Math.min(tightestRemaining, decision.remaining());
                    return evaluate(rules, context, index + 1, remaining, tightestRetryAfter);
                });
    }
}
