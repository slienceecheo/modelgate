package com.modelgate.ratelimit;

import java.time.Duration;

/**
 * The answer for one rule: allowed or not, how much quota is left, and — when refused — how long until the
 * caller should try again.
 */
public record RateLimitDecision(boolean allowed, long remaining, Duration retryAfter) {

    public RateLimitDecision {
        retryAfter = retryAfter == null ? Duration.ZERO : retryAfter;
    }

    public static RateLimitDecision allow(long remaining) {
        return new RateLimitDecision(true, Math.max(0, remaining), Duration.ZERO);
    }

    public static RateLimitDecision reject(Duration retryAfter) {
        return new RateLimitDecision(false, 0, retryAfter == null || retryAfter.isNegative()
                ? Duration.ZERO
                : retryAfter);
    }
}
