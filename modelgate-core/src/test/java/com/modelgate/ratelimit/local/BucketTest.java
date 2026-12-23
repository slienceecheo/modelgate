package com.modelgate.ratelimit.local;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class BucketTest {

    private static RateLimitContext ctx(long now) {
        return new RateLimitContext(null, "a", now);
    }

    @Test
    void tokenBucketAllowsABurstThenRefills() {
        TokenBucket bucket = new TokenBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "token-bucket", 4, 1_000, 0);

        for (int i = 0; i < 4; i++) {
            assertTrue(bucket.tryAcquire(ctx(0), rule).block().allowed(), "burst of 4 should pass");
        }
        assertFalse(bucket.tryAcquire(ctx(0), rule).block().allowed());

        assertTrue(bucket.tryAcquire(ctx(250), rule).block().allowed());
        assertFalse(bucket.tryAcquire(ctx(250), rule).block().allowed());
    }

    @Test
    void tokenBucketDoesNotAccumulateBeyondCapacity() {
        TokenBucket bucket = new TokenBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "token-bucket", 2, 1_000, 0);

        for (int i = 0; i < 2; i++) {
            assertTrue(bucket.tryAcquire(ctx(0), rule).block().allowed());
        }
        for (int i = 0; i < 100; i++) {
            assertFalse(bucket.tryAcquire(ctx(0), rule).block().allowed());
        }

        assertTrue(bucket.tryAcquire(ctx(10_000), rule).block().allowed());
        assertTrue(bucket.tryAcquire(ctx(10_000), rule).block().allowed());
        assertFalse(bucket.tryAcquire(ctx(10_000), rule).block().allowed());
    }

    @Test
    void leakyBucketDrainsAtAFixedRate() {
        LeakyBucket bucket = new LeakyBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "leaky-bucket", 2, 1_000, 0);

        assertTrue(bucket.tryAcquire(ctx(0), rule).block().allowed());
        assertTrue(bucket.tryAcquire(ctx(0), rule).block().allowed());
        assertFalse(bucket.tryAcquire(ctx(0), rule).block().allowed());

        assertTrue(bucket.tryAcquire(ctx(500), rule).block().allowed());
        assertFalse(bucket.tryAcquire(ctx(500), rule).block().allowed());
    }

    @Test
    void leakyBucketRejectionCarriesARetryAfter() {
        LeakyBucket bucket = new LeakyBucket();
        RateLimitRule rule = new RateLimitRule("instance", "a", "leaky-bucket", 1, 1_000, 0);
        bucket.tryAcquire(ctx(0), rule).block();

        assertTrue(bucket.tryAcquire(ctx(0), rule).block().retryAfter().toMillis() > 0);
    }
}
