package com.modelgate.ratelimit;

import java.time.Duration;

/**
 * The answer for one rule: allowed or not, how much quota is left, and — when refused — how long until the
 * caller should try again.
 *
 * <p>The {@code scope} and {@code limit} of the refusing rule travel with a refusal so the response can echo
 * which quota was hit ({@code x-ratelimit-*} headers) instead of only how long to wait. Both are zero for an
 * allowed decision and for a refusal built without a rule.
 */
public record RateLimitDecision(
        boolean allowed,
        long remaining,
        Duration retryAfter,
        String scope,
        long limit) {

    public RateLimitDecision {
        retryAfter = retryAfter == null ? Duration.ZERO : retryAfter;
        scope = scope == null ? "" : scope;
    }

    public static RateLimitDecision allow(long remaining) {
        return new RateLimitDecision(true, Math.max(0, remaining), Duration.ZERO, "", 0);
    }

    public static RateLimitDecision reject(Duration retryAfter) {
        return reject(retryAfter, "", 0);
    }

    public static RateLimitDecision reject(Duration retryAfter, String scope, long limit) {
        return new RateLimitDecision(false, 0,
                retryAfter == null || retryAfter.isNegative() ? Duration.ZERO : retryAfter,
                scope, limit);
    }
}
