package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.ratelimit.RateLimiter;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Classic token bucket: capacity equals the rule's limit, refilled at {@code limit / windowMs}.
 *
 * <p>Unlike the sliding window it permits a burst up to the full capacity after an idle period, because idle
 * time is accumulated rather than forgotten. That is the trade-off callers choose it for — a client that has
 * been quiet may spend its saved-up allowance at once.
 */
public class TokenBucket implements RateLimiter {

    private final Map<String, State> states = new ConcurrentHashMap<>();

    @Override
    public String algorithm() {
        return "token-bucket";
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
            double refillPerMilli = capacity / rule.windowMs();

            if (state.initialised) {
                double elapsed = Math.max(0, now - state.lastRefillMillis);
                state.tokens = Math.min(capacity, state.tokens + elapsed * refillPerMilli);
            } else {
                state.tokens = capacity;
                state.initialised = true;
            }
            state.lastRefillMillis = now;

            if (state.tokens >= 1.0) {
                state.tokens -= 1.0;
                return RateLimitDecision.allow((long) Math.floor(state.tokens));
            }

            long wait = (long) Math.ceil((1.0 - state.tokens) / refillPerMilli);
            return RateLimitDecision.reject(Duration.ofMillis(Math.max(1, wait)));
        }
    }

    private static final class State {
        private double tokens;
        private long lastRefillMillis;
        private boolean initialised;
    }
}
