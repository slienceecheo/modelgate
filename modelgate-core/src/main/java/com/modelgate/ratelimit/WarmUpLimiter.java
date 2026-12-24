package com.modelgate.ratelimit;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A decorator that grows a limit from zero to its configured value over {@code warmupMs}.
 *
 * <p>The point is a cold start: a freshly started instance (or a service just added to a route) should not
 * be hit with full traffic the instant it becomes eligible. Letting it take at most a fraction of its limit at
 * first and widening as the window elapses gives it time to warm its caches and JIT.
 *
 * <p>How the ramp works: at time {@code t} since the first request for this rule, the effective limit is
 * {@code floor(limit * t / warmupMs)}, at least 1 while the rule is in force (a limit of 0 would refuse every
 * request for the entire warm-up, which is not a warm-up, it is an outage). When {@code warmupMs} is 0 the
 * rule is passed through untouched.
 *
 * <p>The ramp is per <em>rule</em>, not per limiter: one {@code LocalSlidingWindow} instance serves every
 * sliding-window rule, but each rule has its own budget and its own start time, so the start is kept in a map
 * keyed by the rule's identity.
 *
 * <p>Time comes from {@link RateLimitContext#nowMillis()} — the same instant the local limiters already use —
 * so a test can drive the ramp by handing in a later context rather than by sleeping. (For the Redis
 * limiters the script reads the server clock for the window itself; the ramp is a client-side decision about
 * what limit to pass down, and using the context's clock keeps it deterministic.)
 *
 * <p>This is a decorator around any {@link RateLimiter}: it decides only what limit to pass down, so it
 * behaves the same whether the underlying window is local, Redis-backed, a token bucket or a leaky bucket.
 */
public final class WarmUpLimiter implements RateLimiter {

    private final RateLimiter delegate;

    /** When each rule's warm-up began, keyed by rule identity; absent until that rule's first request. */
    private final Map<String, Long> startedAt = new ConcurrentHashMap<>();

    public WarmUpLimiter(RateLimiter delegate) {
        this.delegate = delegate;
    }

    @Override
    public String algorithm() {
        return delegate.algorithm();
    }

    @Override
    public reactor.core.publisher.Mono<RateLimitDecision> tryAcquire(RateLimitContext context, RateLimitRule rule) {
        RateLimitRule effective = effectiveRule(rule, context.nowMillis());
        return delegate.tryAcquire(context, effective)
                .map(decision -> relabel(decision, rule));
    }

    /**
     * The rule with its limit scaled to the current point of the ramp. A warm-up of 0 (or a negative one)
     * means no ramp at all: the rule is returned untouched.
     *
     * <p>The start time is recorded on the first request for a rule, so the ramp is measured from when this
     * rule first saw traffic rather than from process start — a replica that starts, idles for ten minutes and
     * then takes traffic should still get its warm-up when the traffic arrives.
     */
    RateLimitRule effectiveRule(RateLimitRule rule, long nowMillis) {
        long warmupMs = rule.warmupMs();
        if (warmupMs <= 0) {
            return rule;
        }
        String key = ruleKey(rule);
        long started = startedAt.computeIfAbsent(key, ignored -> nowMillis);

        long elapsed = Math.max(0, nowMillis - started);
        if (elapsed >= warmupMs) {
            return rule;
        }
        long scaled = Math.max(1, rule.limit() * elapsed / warmupMs);
        return new RateLimitRule(rule.scope(), rule.target(), rule.algorithm(), scaled, rule.windowMs(),
                warmupMs);
    }

    private static String ruleKey(RateLimitRule rule) {
        return rule.scope() + '|' + rule.target() + '|' + rule.algorithm() + '|' + rule.limit() + '|'
                + rule.windowMs();
    }

    /**
     * The decision must report the rule's configured limit, not the warmed-up one: a caller that sees
     * {@code x-ratelimit-limit-requests: 3} during a 10-request ramp should still be told 10 is the quota it is
     * being warmed up to.
     */
    private static RateLimitDecision relabel(RateLimitDecision decision, RateLimitRule rule) {
        if (decision.allowed()) {
            return decision;
        }
        return RateLimitDecision.reject(decision.retryAfter(), rule.scope(), rule.limit());
    }
}
