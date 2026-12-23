package com.modelgate.ratelimit;

import com.modelgate.ratelimit.RateLimitContext;

/**
 * One rate-limiting algorithm.
 *
 * <p>Asynchronous on purpose: the Redis implementations do a network round trip, and blocking a Netty event
 * loop to wait for it would stall every other request on that loop. Local implementations wrap their work in
 * {@code Mono.fromCallable}, which runs on the subscribing thread and costs nothing extra.
 */
public interface RateLimiter {

    /** The configured name of this algorithm, matching {@link RateLimitRule#algorithm()}. */
    String algorithm();

    RateLimitDecision tryAcquire(RateLimitContext context, RateLimitRule rule);
}
