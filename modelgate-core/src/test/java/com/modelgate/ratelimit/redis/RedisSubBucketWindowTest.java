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
class RedisSubBucketWindowTest {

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

    @Test
    void allowsUpToTheLimit() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(2), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 5, 1_000, 0);

        for (int i = 0; i < 5; i++) {
            assertTrue(limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed());
        }
        RateLimitDecision rejected = limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block();
        assertFalse(rejected.allowed());
        assertTrue(rejected.retryAfter().toMillis() > 0);
    }

    @Test
    void subBucketStaysWithinOneBucketOfTheLimit() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(2), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 50, 1_000, 0);

        int admitted = 0;
        for (int i = 0; i < 200; i++) {
            if (limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed()) {
                admitted++;
            }
        }

        assertTrue(admitted >= 45 && admitted <= 55, "admitted " + admitted + ", expected 50 +/- one bucket");
    }

    @Test
    void concurrentCallersNeverExceedTheLimitByMuch() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(5), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 40, 1_000, 0);
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 200).parallel().forEach(i -> {
            if (limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block().allowed()) {
                admitted.incrementAndGet();
            }
        });

        assertTrue(admitted.get() >= 40 && admitted.get() <= 44, "admitted " + admitted.get());
    }

    @Test
    void memoryStaysConstantRegardlessOfTraffic() {
        RedisSubBucketWindow limiter = new RedisSubBucketWindow(template, Duration.ofSeconds(2), 10);
        RateLimitRule r = new RateLimitRule("instance", "a", "redis-sub-bucket", 10_000, 1_000, 0);

        for (int i = 0; i < 500; i++) {
            limiter.tryAcquire(new RateLimitContext(null, "a", 0), r).block();
        }

        Long keys = template.keys("rl:*").count().block();
        assertTrue(keys != null && keys <= 12, "expected a bounded number of bucket keys, saw " + keys);
    }
}
