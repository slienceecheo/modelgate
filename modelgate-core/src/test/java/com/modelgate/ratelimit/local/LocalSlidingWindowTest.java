package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class LocalSlidingWindowTest {

    private static RateLimitRule rule(long limit, long windowMs) {
        return new RateLimitRule("instance", "a", "sliding-window", limit, windowMs, 0);
    }

    private static RateLimitContext ctx(long now) {
        return new RateLimitContext(null, "a", now);
    }

    @Test
    void allowsExactlyUpToTheLimit() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(3, 1_000);

        assertTrue(limiter.tryAcquire(ctx(0), r).block().allowed());
        assertTrue(limiter.tryAcquire(ctx(0), r).block().allowed());
        assertTrue(limiter.tryAcquire(ctx(0), r).block().allowed());

        RateLimitDecision fourth = limiter.tryAcquire(ctx(0), r).block();
        assertFalse(fourth.allowed());
        assertTrue(fourth.retryAfter().toMillis() > 0);
    }

    @Test
    void remainingCountsDown() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(5, 1_000);

        assertEquals(4, limiter.tryAcquire(ctx(0), r).block().remaining());
        assertEquals(3, limiter.tryAcquire(ctx(0), r).block().remaining());
    }

    @Test
    void windowSlidesForward() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(2, 1_000);

        assertTrue(limiter.tryAcquire(ctx(0), r).block().allowed());
        assertTrue(limiter.tryAcquire(ctx(500), r).block().allowed());
        assertFalse(limiter.tryAcquire(ctx(600), r).block().allowed());

        assertTrue(limiter.tryAcquire(ctx(1_001), r).block().allowed());
    }

    @Test
    void differentTargetsDoNotShareCounters() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(1, 1_000);

        assertTrue(limiter.tryAcquire(ctx(0), r).block().allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "b", 0), r).block().allowed());
    }

    @Test
    void apiKeyScopedRulesCountPerKey() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = new RateLimitRule("api_key", "*", "sliding-window", 1, 1_000, 0);

        assertTrue(limiter.tryAcquire(new RateLimitContext("k1", "a", 0), r).block().allowed());
        assertFalse(limiter.tryAcquire(new RateLimitContext("k1", "a", 0), r).block().allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext("k2", "a", 0), r).block().allowed());
    }

    @Test
    void concurrentCallersNeverExceedTheLimit() {
        LocalSlidingWindow limiter = new LocalSlidingWindow();
        RateLimitRule r = rule(50, 10_000);
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 400).parallel().forEach(i -> {
            if (limiter.tryAcquire(ctx(0), r).block().allowed()) {
                admitted.incrementAndGet();
            }
        });

        assertEquals(50, admitted.get());
    }
}
