package com.modelgate.ratelimit;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One limiter instance per algorithm name. A limiter keeps per-counter state, so reusing the instance is the
 * point: creating a new one per request would reset every window.
 */
public class RateLimiterRegistry {

    private final RateLimiterFactory factory;
    private final Map<String, RateLimiter> limiters = new ConcurrentHashMap<>();

    public RateLimiterRegistry(RateLimiterFactory factory) {
        this.factory = factory;
    }

    public RateLimiter forRule(RateLimitRule rule) {
        return limiters.computeIfAbsent(rule.algorithm(), factory::create);
    }
}
