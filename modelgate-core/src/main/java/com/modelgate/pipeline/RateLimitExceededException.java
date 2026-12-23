package com.modelgate.pipeline;

import java.time.Duration;

/** A rate limit rule refused this request. Carries how long the caller should wait. */
public class RateLimitExceededException extends RuntimeException {

    private final Duration retryAfter;
    private final String instanceName;

    public RateLimitExceededException(Duration retryAfter, String instanceName) {
        super("rate limit exceeded for " + instanceName);
        this.retryAfter = retryAfter == null || retryAfter.isNegative() ? Duration.ZERO : retryAfter;
        this.instanceName = instanceName;
    }

    public Duration retryAfter() {
        return retryAfter;
    }

    public String instanceName() {
        return instanceName;
    }
}
