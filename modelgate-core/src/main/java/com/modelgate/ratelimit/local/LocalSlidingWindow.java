package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.ratelimit.RateLimiter;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A sliding window counted per counter key, in this process only.
 *
 * <p>Exact rather than bucketed: it keeps the timestamp of every admitted request in the window, so the count
 * is precise at any instant. That precision costs memory proportional to the limit (one long per admitted
 * request), which is why the Redis variant offers a bucketed alternative for large limits.
 *
 * <p>Each counter is guarded by its own monitor so contention stays per-target rather than global — a busy
 * instance must not slow down requests to a different one.
 */
public class LocalSlidingWindow implements RateLimiter {

    private final Map<String, Deque<Long>> admittedAt = new ConcurrentHashMap<>();

    @Override
    public String algorithm() {
        return "sliding-window";
    }

    @Override
    public reactor.core.publisher.Mono<RateLimitDecision> tryAcquire(RateLimitContext context,
            RateLimitRule rule) {
        return reactor.core.publisher.Mono.fromCallable(() -> decide(context, rule));
    }

    private RateLimitDecision decide(RateLimitContext context, RateLimitRule rule) {
        String key = key(context, rule);
        Deque<Long> timestamps = admittedAt.computeIfAbsent(key, ignored -> new ArrayDeque<>());

        synchronized (timestamps) {
            long now = context.nowMillis();
            long windowStart = now - rule.windowMs();
            while (!timestamps.isEmpty() && timestamps.peekFirst() <= windowStart) {
                timestamps.pollFirst();
            }

            if (timestamps.size() < rule.limit()) {
                timestamps.addLast(now);
                return RateLimitDecision.allow(rule.limit() - timestamps.size());
            }

            long oldest = timestamps.peekFirst() == null ? now : timestamps.peekFirst();
            long wait = Math.max(1, oldest + rule.windowMs() - now);
            return RateLimitDecision.reject(Duration.ofMillis(wait));
        }
    }

    /**
     * The counter this request belongs to. The rule's {@code *} target is a matcher, never a counter: every
     * instance (or api key) that matches a wildcard rule gets its own counter, so one noisy caller cannot
     * exhaust another's quota.
     */
    static String key(RateLimitContext context, RateLimitRule rule) {
        return RateLimitRule.SCOPE_API_KEY.equals(rule.scope())
                ? "api:" + String.valueOf(context.apiKeyId())
                : "inst:" + String.valueOf(context.instanceName());
    }
}
