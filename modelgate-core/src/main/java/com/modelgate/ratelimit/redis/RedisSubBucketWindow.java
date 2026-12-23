package com.modelgate.ratelimit.redis;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.ratelimit.RateLimiter;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

/**
 * Sliding window approximated by a fixed number of sub-bucket counters.
 *
 * <p>Why an alternative to the exact sorted-set window: a sorted set costs one member per admitted request, so
 * a limit of a thousand requests per second leaves a thousand entries per key. This implementation keeps
 * {@code bucketCount} counters per key whatever the traffic — a handful of integers instead of hundreds.
 *
 * <p>The price is precision at the window edge: the oldest bucket is counted <em>weighted by the fraction of
 * it that still lies inside the window</em>, so up to one bucket's worth of requests can slip through (the
 * error is bounded by {@code limit / bucketCount}). The estimate errs on the permissive side, which is the
 * direction that keeps a legitimate caller from being refused by an artefact of rounding.
 */
public class RedisSubBucketWindow extends RedisRateLimiter implements RateLimiter {

    private static final RedisScript<Long> SCRIPT =
            RedisScript.of(LuaScripts.SUB_BUCKET_WINDOW, Long.class);

    private final int buckets;

    public RedisSubBucketWindow(ReactiveStringRedisTemplate template, Duration timeout, int buckets) {
        super(template, timeout);
        this.buckets = buckets <= 1 ? 10 : buckets;
    }

    @Override
    public String algorithm() {
        return "redis-sub-bucket";
    }

    @Override
    public Mono<RateLimitDecision> tryAcquire(RateLimitContext context, RateLimitRule rule) {
        String target = RateLimitRule.SCOPE_API_KEY.equals(rule.scope())
                ? String.valueOf(context.apiKeyId())
                : String.valueOf(context.instanceName());
        String key = RedisRateLimiter.key(rule.scope(), target);

        return eval(SCRIPT, List.of(key), List.of(
                String.valueOf(rule.windowMs()),
                String.valueOf(rule.limit()),
                String.valueOf(buckets)))
                .map(result -> RedisZsetSlidingWindow.toDecision(result, rule));
    }
}
