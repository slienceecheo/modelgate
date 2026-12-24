package com.modelgate.ratelimit;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One limiter instance per algorithm name. A limiter keeps per-counter state, so reusing the instance is the
 * point: creating a new one per request would reset every window.
 *
 * <p>A rule with {@code warmupMs > 0} gets its underlying limiter wrapped in a {@link WarmUpLimiter}. The
 * decorator is cached per rule identity (and that is where its ramp state lives), while the delegate stays the
 * shared per-algorithm instance — the ramp changes only the limit it passes down, so the window counts stay
 * where they always were.
 */
public class RateLimiterRegistry {

    private final RateLimiterFactory factory;
    private final Map<String, RateLimiter> limiters = new ConcurrentHashMap<>();
    private final Map<String, RateLimiter> warmUpLimiters = new ConcurrentHashMap<>();

    public RateLimiterRegistry(RateLimiterFactory factory) {
        this.factory = factory;
    }

    public RateLimiter forRule(RateLimitRule rule) {
        RateLimiter base = limiters.computeIfAbsent(rule.algorithm(), factory::create);
        if (rule.warmupMs() <= 0) {
            return base;
        }
        String key = rule.scope() + '|' + rule.target() + '|' + rule.algorithm() + '|' + rule.limit()
                + '|' + rule.windowMs() + '|' + rule.warmupMs();
        return warmUpLimiters.computeIfAbsent(key, ignored -> new WarmUpLimiter(base));
    }
}
