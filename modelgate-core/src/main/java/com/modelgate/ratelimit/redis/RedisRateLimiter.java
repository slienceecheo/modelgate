package com.modelgate.ratelimit.redis;

import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

/**
 * Shared plumbing for the Redis limiters: run a Lua script with a timeout and turn any failure into the
 * fail-open sentinel.
 *
 * <p>Failing open is a deliberate choice (see spec §5.5): the limiter exists to protect the upstream, and a
 * Redis outage that refused every request would be a larger problem than the abuse it is meant to stop. The
 * sentinel is {@code -1}, chosen so that no script result can ever equal it — see {@link LuaScripts}.
 */
abstract class RedisRateLimiter {

    static final long REDIS_FAILED = -1L;

    protected final ReactiveStringRedisTemplate template;
    protected final Duration timeout;

    protected RedisRateLimiter(ReactiveStringRedisTemplate template, Duration timeout) {
        this.template = template;
        this.timeout = timeout == null || timeout.isZero() ? Duration.ofMillis(500) : timeout;
    }

    /** Run a script; a Redis error or a timeout yields {@link #REDIS_FAILED} rather than an error signal. */
    protected Mono<Long> eval(RedisScript<Long> script, List<String> keys, List<String> args) {
        if (template == null) {
            return Mono.just(REDIS_FAILED);
        }
        return template.execute(script, keys, args)
                .next()
                .timeout(timeout)
                .onErrorReturn(REDIS_FAILED)
                .switchIfEmpty(Mono.just(REDIS_FAILED));
    }

    /** The Redis key for this limiter: scope plus the concrete target, never a wildcard. */
    static String key(String scope, String target) {
        return "rl:" + scope + ":" + target;
    }
}
