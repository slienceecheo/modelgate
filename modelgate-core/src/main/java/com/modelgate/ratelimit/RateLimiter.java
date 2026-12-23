package com.modelgate.ratelimit;

import reactor.core.publisher.Mono;

/**
 * One rate-limiting algorithm.
 *
 * <p>Asynchronous on purpose: the Redis implementations do a network round trip, and blocking a Netty event
 * loop to wait for it would stall every other request on that loop. Returning a {@code Mono} keeps that round
 * trip off the caller's thread without any explicit scheduler hop — the reactive Redis client resumes the
 * pipeline when the script answer arrives. Local implementations wrap their (fast, in-memory) work in
 * {@code Mono.fromCallable}, which runs inline.
 */
public interface RateLimiter {

    /** The configured name of this algorithm, matching {@link RateLimitRule#algorithm()}. */
    String algorithm();

    Mono<RateLimitDecision> tryAcquire(RateLimitContext context, RateLimitRule rule);
}
