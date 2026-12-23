package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.ratelimit.RateLimiter;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Leaky bucket: requests accumulate in a virtual queue that drains at {@code limit / windowMs}.
 *
 * <p>The difference from a token bucket is what happens to idle time: a leaky bucket does not bank it. A
 * client that has been quiet for an hour still gets exactly one queue slot at a time when the queue is full,
 * which is what an upstream that cannot absorb bursts needs.
 */
public class LeakyBucket implements RateLimiter {

    private final Map<String, State> states = new ConcurrentHashMap<>();

    @Override
    public String algorithm() {
        return "leaky-bucket";
    }

    @Override
    public reactor.core.publisher.Mono<RateLimitDecision> tryAcquire(RateLimitContext context,
            RateLimitRule rule) {
        return reactor.core.publisher.Mono.fromCallable(() -> decide(context, rule));
    }

    private RateLimitDecision decide(RateLimitContext context, RateLimitRule rule) {
        State state = states.computeIfAbsent(LocalSlidingWindow.key(context, rule), ignored -> new State());
        synchronized (state) {
            long now = context.nowMillis();
            double capacity = rule.limit();
            double drainPerMilli = capacity / rule.windowMs();

            if (state.initialised) {
                double drained = Math.max(0, now - state.lastDrainMillis) * drainPerMilli;
                state.level = Math.max(0, state.level - drained);
            } else {
                state.initialised = true;
            }
            state.lastDrainMillis = now;

            if (state.level + 1.0 <= capacity) {
                state.level += 1.0;
                return RateLimitDecision.allow((long) Math.floor(capacity - state.level));
            }

            long wait = (long) Math.ceil((state.level + 1.0 - capacity) / drainPerMilli);
            return RateLimitDecision.reject(Duration.ofMillis(Math.max(1, wait)));
        }
    }

    private static final class State {
        private double level;
        private long lastDrainMillis;
        private boolean initialised;
    }
}
