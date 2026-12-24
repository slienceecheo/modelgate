package com.modelgate.ratelimit;

import com.modelgate.ratelimit.local.LocalSlidingWindow;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The warm-up ramp: a rule with {@code warmupMs > 0} starts at a fraction of its limit and grows to the full
 * value over the window.
 *
 * <p>The clock is injected so the ramp can be walked through without sleeping.
 */
class WarmUpLimiterTest {

    private final AtomicLong now = new AtomicLong(1_000_000L);   // kept for the test context only

    private RateLimitRule rule(long limit, long warmupMs) {
        return new RateLimitRule("instance", "i-1", "sliding-window", limit, 60_000, warmupMs);
    }

    private RateLimitContext ctx() {
        return RateLimitContext.at(null, "i-1", now.get());
    }

    @Test
    void aRuleWithNoWarmupIsPassedThroughUnchanged() {
        WarmUpLimiter limiter = new WarmUpLimiter(new LocalSlidingWindow());
        RateLimitRule rule = rule(10, 0);

        assertEquals(rule, limiter.effectiveRule(rule, now.get()),
                "warmupMs=0 means no ramp at all");
    }

    /**
     * At the first request the effective limit is 1 (not 0: zero would refuse every request for the whole
     * warm-up). Halfway through it is half the configured limit.
     */
    @Test
    void theEffectiveLimitGrowsFromOneToTheConfiguredValue() {
        WarmUpLimiter limiter = new WarmUpLimiter(new LocalSlidingWindow());
        RateLimitRule rule = rule(10, 1000);

        long start = now.get();
        assertEquals(1, limiter.effectiveRule(rule, start).limit(), "t=0 gives 1, not 0");

        assertEquals(5, limiter.effectiveRule(rule, start + 500).limit(), "t=50% gives half the limit");
        assertEquals(10, limiter.effectiveRule(rule, start + 1000).limit(), "t=100% gives the full limit");
        assertEquals(10, limiter.effectiveRule(rule, start + 5000).limit(), "past the window stays at full");
    }

    /** The ramp is measured from the first request for the rule, not from process start. */
    @Test
    void theRampStartsAtTheFirstRequestNotAtProcessStart() {
        WarmUpLimiter limiter = new WarmUpLimiter(new LocalSlidingWindow());
        RateLimitRule rule = rule(10, 1000);

        // First request long after the clock was set: the ramp begins here.
        long first = 5_000_000L;
        assertEquals(1, limiter.effectiveRule(rule, first).limit());
        assertEquals(5, limiter.effectiveRule(rule, first + 500).limit());
    }

    /** Two rules with different warm-up windows keep separate ramps. */
    @Test
    void twoRulesKeepSeparateRamps() {
        WarmUpLimiter limiter = new WarmUpLimiter(new LocalSlidingWindow());
        RateLimitRule slow = new RateLimitRule("instance", "a", "sliding-window", 10, 60_000, 1000);
        RateLimitRule fast = new RateLimitRule("instance", "b", "sliding-window", 10, 60_000, 100);

        long start = now.get();
        limiter.effectiveRule(slow, start);
        limiter.effectiveRule(fast, start);

        assertEquals(5, limiter.effectiveRule(slow, start + 500).limit(), "the slow ramp is halfway");
        assertEquals(10, limiter.effectiveRule(fast, start + 500).limit(), "the fast ramp is done by now");
    }

    /**
     * During the ramp a caller is refused once the scaled limit is reached, and the refusal still reports the
     * configured limit (not the scaled one) — the caller should be told what quota it is being warmed up to.
     */
    @Test
    void aRefusalDuringTheRampReportsTheConfiguredLimit() {
        WarmUpLimiter limiter = new WarmUpLimiter(new LocalSlidingWindow());
        RateLimitRule rule = rule(10, 1000);
        long start = now.get();

        // At t=0 the scaled limit is 1: the first request is admitted, the second refused.
        RateLimitDecision first = limiter.tryAcquire(RateLimitContext.at(null, "i-1", start), rule).block();
        assertTrue(first.allowed());
        RateLimitDecision second = limiter.tryAcquire(RateLimitContext.at(null, "i-1", start), rule).block();
        assertFalse(second.allowed(), "the scaled limit is 1 at t=0");
        assertEquals(10, second.limit(), "the refusal must report the configured limit, not the scaled one");
    }

    /** After the warm-up window the limiter behaves exactly like the plain one. */
    @Test
    void afterTheWarmupTheFullLimitIsAvailable() {
        WarmUpLimiter limiter = new WarmUpLimiter(new LocalSlidingWindow());
        RateLimitRule rule = rule(5, 100);
        long start = now.get();
        limiter.effectiveRule(rule, start);

        int admitted = 0;
        for (int i = 0; i < 10; i++) {
            if (limiter.tryAcquire(RateLimitContext.at(null, "i-1", start + 500), rule).block().allowed()) {
                admitted++;
            }
        }
        assertEquals(5, admitted, "past the ramp the limit is the configured 5");
    }
}
