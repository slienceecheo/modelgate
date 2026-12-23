package com.modelgate.ratelimit;

import com.modelgate.control.ConfigSnapshot;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RateLimiterFactoryTest {

    private static RateLimiterFactory localOnly() {
        return RateLimiterFactory.forTest(null, false);
    }

    @Test
    void localAlgorithmsAreAvailableWithoutRedis() {
        RateLimiterFactory factory = localOnly();

        assertEquals("sliding-window", factory.create("sliding-window").algorithm());
        assertEquals("token-bucket", factory.create("token-bucket").algorithm());
        assertEquals("leaky-bucket", factory.create("leaky-bucket").algorithm());
    }

    @Test
    void redisAlgorithmsDegradeToLocalWhenRedisIsDisabled() {
        RateLimiterFactory factory = localOnly();

        RateLimiter substituted = factory.create("redis-sliding-window");

        assertEquals("sliding-window", substituted.algorithm(),
                "without Redis the redis algorithm must run as the local equivalent, not fail");
    }

    @Test
    void unknownAlgorithmFallsBackToSlidingWindow() {
        assertEquals("sliding-window", localOnly().create("does-not-exist").algorithm());
    }

    @Test
    void registryReusesOneLimiterPerAlgorithm() {
        RateLimiterRegistry registry = new RateLimiterRegistry(localOnly());
        RateLimitRule rule = new RateLimitRule("instance", "a", "sliding-window", 5, 1_000, 0);

        assertSame(registry.forRule(rule), registry.forRule(rule));
    }
}
