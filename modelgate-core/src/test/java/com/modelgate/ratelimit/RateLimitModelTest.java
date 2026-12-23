package com.modelgate.ratelimit;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class RateLimitModelTest {

    @Test
    void blankAlgorithmDefaultsToSlidingWindow() {
        RateLimitRule rule = new RateLimitRule("instance", "a", null, 10, 1000, 0);

        assertEquals("sliding-window", rule.algorithm());
    }

    @Test
    void nonPositiveWindowFallsBackToOneSecond() {
        RateLimitRule rule = new RateLimitRule("instance", "a", "token-bucket", 10, 0, 0);

        assertEquals(1_000, rule.windowMs());
    }

    @Test
    void nonPositiveLimitIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new RateLimitRule("instance", "a", "sliding-window", 0, 1000, 0));
    }

    @Test
    void allowAndRejectCarryTheRightShape() {
        assertTrue(RateLimitDecision.allow(3).allowed());
        assertEquals(3, RateLimitDecision.allow(3).remaining());

        RateLimitDecision rejected = RateLimitDecision.reject(Duration.ofMillis(250));
        assertFalse(rejected.allowed());
        assertEquals(0, rejected.remaining());
        assertEquals(Duration.ofMillis(250), rejected.retryAfter());
    }

    @Test
    void perSecondHelperBuildsAnInstanceRule() {
        RateLimitRule rule = RateLimitRule.perSecond("a", 5);

        assertEquals("instance", rule.scope());
        assertEquals("sliding-window", rule.algorithm());
        assertEquals(1_000, rule.windowMs());
    }
}
