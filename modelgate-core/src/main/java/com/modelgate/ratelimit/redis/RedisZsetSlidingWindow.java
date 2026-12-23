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
import java.util.UUID;

/**
 * Exact sliding window across replicas, kept in a Redis sorted set.
 *
 * <p>Judgement and recording happen in one Lua script, so there is no gap between "is there room?" and "note
 * this request": a replica cannot pass on the strength of a count another replica is about to change. The
 * script reads Redis {@code TIME} (see {@link LuaScripts}), which is what makes the window the same on every
 * replica regardless of their own clocks.
 *
 * <p>Never blocks: the script runs over the reactive Redis template and the decision is mapped when the answer
 * arrives.
 */
public class RedisZsetSlidingWindow extends RedisRateLimiter implements RateLimiter {

    private static final RedisScript<Long> SCRIPT =
            RedisScript.of(LuaScripts.ZSET_SLIDING_WINDOW, Long.class);

    public RedisZsetSlidingWindow(ReactiveStringRedisTemplate template, Duration timeout) {
        super(template, timeout);
    }

    @Override
    public String algorithm() {
        return "redis-sliding-window";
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
                UUID.randomUUID().toString()))
                .map(result -> toDecision(result, rule));
    }

    static RateLimitDecision toDecision(Long result, RateLimitRule rule) {
        if (result == null || result == RedisRateLimiter.REDIS_FAILED) {
            // Redis unreachable: fail open.
            return RateLimitDecision.allow(rule.limit());
        }
        if (result >= 0) {
            return RateLimitDecision.allow(result);
        }
        return RateLimitDecision.reject(Duration.ofMillis(-result - 1));
    }
}
