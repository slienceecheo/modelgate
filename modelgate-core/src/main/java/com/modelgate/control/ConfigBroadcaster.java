package com.modelgate.control;

import com.modelgate.ratelimit.RateLimiterProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Announces a new config version on the Redis channel every replica listens to.
 *
 * <p>Best-effort: if Redis is disabled or the publish fails, the version is still in the database and the
 * periodic reconciler will pick it up within its interval. The broadcast exists to make a change take effect
 * quickly, not to make it take effect at all.
 */
@Component
public class ConfigBroadcaster {

    public static final String CHANNEL = "gateway:config";

    private static final Logger LOG = LoggerFactory.getLogger(ConfigBroadcaster.class);

    private final ReactiveStringRedisTemplate template;
    private final RateLimiterProperties properties;

    public ConfigBroadcaster(org.springframework.beans.factory.ObjectProvider<ReactiveStringRedisTemplate> template,
            RateLimiterProperties properties) {
        this.template = template.getIfAvailable();
        this.properties = properties;
    }

    public void publish(int version) {
        if (!properties.enabled() || template == null) {
            return;
        }
        try {
            template.convertAndSend(CHANNEL, String.valueOf(version)).block();
        } catch (RuntimeException e) {
            LOG.warn("could not broadcast config version {}; the reconciler will catch up: {}",
                    version, e.toString());
        }
    }
}
