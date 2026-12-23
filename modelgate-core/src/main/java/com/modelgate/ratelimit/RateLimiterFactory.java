package com.modelgate.ratelimit;

import com.modelgate.ratelimit.local.LeakyBucket;
import com.modelgate.ratelimit.local.LocalSlidingWindow;
import com.modelgate.ratelimit.local.TokenBucket;
import com.modelgate.ratelimit.redis.RedisSubBucketWindow;
import com.modelgate.ratelimit.redis.RedisZsetSlidingWindow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Maps a configured algorithm name onto an implementation.
 *
 * <p>Whether the Redis algorithms are available is decided by {@link RateLimiterProperties#enabled()}, not by
 * whether a template bean exists — Spring Boot always provides one when the starter is on the classpath, even
 * with nothing listening. When Redis is off, the two Redis algorithms run as the local sliding window and log a
 * warning, so a dev profile needs no Redis server.
 */
@Component
public class RateLimiterFactory {

    private static final Logger LOG = LoggerFactory.getLogger(RateLimiterFactory.class);

    private final ReactiveStringRedisTemplate template;
    private final RateLimiterProperties properties;

    @org.springframework.beans.factory.annotation.Autowired
    public RateLimiterFactory(ObjectProvider<ReactiveStringRedisTemplate> template,
            RateLimiterProperties properties) {
        this(template.getIfAvailable(), properties);
    }

    RateLimiterFactory(ReactiveStringRedisTemplate template, RateLimiterProperties properties) {
        this.template = template;
        this.properties = properties == null ? RateLimiterProperties.disabled() : properties;
    }

    public boolean redisAvailable() {
        return properties.enabled() && template != null;
    }

    public RateLimiter create(String algorithm) {
        String name = algorithm == null || algorithm.isBlank() ? "sliding-window" : algorithm;
        return switch (name) {
            case "token-bucket" -> new TokenBucket();
            case "leaky-bucket" -> new LeakyBucket();
            case "redis-sliding-window" -> redisAvailable()
                    ? new RedisZsetSlidingWindow(template, Duration.ofMillis(properties.timeoutMs()))
                    : degraded(name);
            case "redis-sub-bucket" -> redisAvailable()
                    ? new RedisSubBucketWindow(template, Duration.ofMillis(properties.timeoutMs()),
                            properties.buckets())
                    : degraded(name);
            default -> new LocalSlidingWindow();
        };
    }

    private LocalSlidingWindow degraded(String name) {
        LOG.warn("rate limiter '{}' requested but Redis is disabled; using the local sliding window", name);
        return new LocalSlidingWindow();
    }

    /** Build a factory around an explicit template — for tests and non-Spring callers. */
    public static RateLimiterFactory forTest(ReactiveStringRedisTemplate template, boolean redisEnabled) {
        return new RateLimiterFactory(template, new RateLimiterProperties(redisEnabled, 500, 10));
    }
}
