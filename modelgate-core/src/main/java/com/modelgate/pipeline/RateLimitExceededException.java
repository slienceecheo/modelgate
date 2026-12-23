package com.modelgate.pipeline;

import java.time.Duration;

/**
 * A rate limit rule refused this request.
 *
 * <p>Carries the scope and limit of the rule that refused, so the 429 response can echo the quota that was
 * hit (the {@code x-ratelimit-*} headers) rather than only how long to wait.
 */
public class RateLimitExceededException extends RuntimeException {

    private final Duration retryAfter;
    private final String instanceName;
    private final String scope;
    private final long limit;

    public RateLimitExceededException(Duration retryAfter, String instanceName, String scope, long limit) {
        super("rate limit exceeded for " + instanceName);
        this.retryAfter = retryAfter == null || retryAfter.isNegative() ? Duration.ZERO : retryAfter;
        this.instanceName = instanceName;
        this.scope = scope == null ? "instance" : scope;
        this.limit = limit;
    }

    public RateLimitExceededException(Duration retryAfter, String instanceName) {
        this(retryAfter, instanceName, "instance", 0);
    }

    public Duration retryAfter() {
        return retryAfter;
    }

    public String instanceName() {
        return instanceName;
    }

    public String scope() {
        return scope;
    }

    public long limit() {
        return limit;
    }
}
