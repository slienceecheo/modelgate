package com.modelgate.ratelimit.redis;

import com.modelgate.ratelimit.RateLimitContext;
import com.modelgate.ratelimit.RateLimitDecision;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("redis")
class RedisZsetSlidingWindowTest {

    static GenericContainer<?> redis;
    static LettuceConnectionFactory factory;
    static ReactiveStringRedisTemplate template;

    @BeforeAll
    static void startRedis() {
        redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);
        redis.start();
        factory = new LettuceConnectionFactory(redis.getHost(), redis.getMappedPort(6379));
        factory.afterPropertiesSet();
        template = new ReactiveStringRedisTemplate(factory);
    }

    @AfterAll
    static void stopRedis() {
        if (factory != null) {
            factory.destroy();
        }
        if (redis != null) {
            redis.stop();
        }
    }

    @BeforeEach
    void flush() {
        template.execute(connection -> connection.serverCommands().flushAll()).blockLast();
    }

    private static RateLimitRule rule(long limit, long windowMs) {
        return new RateLimitRule("instance", "a", "redis-sliding-window", limit, windowMs, 0);
    }

    @Test
    void allowsUpToTheLimitAndThenRejects() {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(2));
        RateLimitRule r = rule(3, 2_000);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());

        RateLimitDecision rejected = limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block();
        assertFalse(rejected.allowed());
        assertTrue(rejected.retryAfter().toMillis() > 0);
    }

    @Test
    void windowExpiresAndTrafficResumes() throws Exception {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(2));
        RateLimitRule r = rule(2, 500);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
        assertFalse(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());

        Thread.sleep(600);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
    }

    @Test
    void concurrentCallersNeverExceedTheLimit() {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(5));
        RateLimitRule r = rule(40, 10_000);
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 200).parallel().forEach(i -> {
            if (limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed()) {
                admitted.incrementAndGet();
            }
        });

        assertEquals(40, admitted.get());
    }

    @Test
    void localClockIsIrrelevantToTheWindow() {
        RedisZsetSlidingWindow limiter = new RedisZsetSlidingWindow(template, Duration.ofSeconds(2));
        RateLimitRule r = rule(2, 5_000);

        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
        assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 9_999_999_999L), r).block().allowed());
        assertFalse(limiter.tryAcquire(new RateLimitContext(null, "a", -5_000L), r).block().allowed());
    }
}
