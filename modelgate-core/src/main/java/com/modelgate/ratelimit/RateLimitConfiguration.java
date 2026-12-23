package com.modelgate.ratelimit;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Wires the rate limiter factory and its per-algorithm cache. */
@Configuration
public class RateLimitConfiguration {

    @Bean
    public RateLimiterRegistry rateLimiterRegistry(RateLimiterFactory factory) {
        return new RateLimiterRegistry(factory);
    }
}
