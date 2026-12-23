package com.modelgate.ratelimit;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Redis settings for the rate limiters.
 *
 * @param enabled   whether Redis-backed algorithms are used at all. An explicit switch, not "is a template
 *                  bean present": Spring Boot auto-configuration supplies a {@code ReactiveStringRedisTemplate}
 *                  whenever the starter is on the classpath, with or without a server behind it, so bean
 *                  presence says nothing about availability
 * @param timeoutMs how long one script call may take before it counts as a Redis failure (fail open)
 * @param buckets   sub-bucket count for the bucketed sliding window
 */
@ConfigurationProperties("gateway.redis")
public record RateLimiterProperties(boolean enabled, long timeoutMs, int buckets) {

    public RateLimiterProperties {
        timeoutMs = timeoutMs <= 0 ? 500 : timeoutMs;
        buckets = buckets <= 1 ? 10 : buckets;
    }

    public static RateLimiterProperties defaults() {
        return new RateLimiterProperties(true, 500, 10);
    }

    public static RateLimiterProperties disabled() {
        return new RateLimiterProperties(false, 500, 10);
    }
}
