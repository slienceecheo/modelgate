package com.modelgate.control;

import com.modelgate.ratelimit.RateLimiterProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Announces a new config version on the Redis channel every replica listens to.
 *
 * <p>Best-effort: if the publish fails, the version is still in the database and the periodic reconciler will
 * pick it up within its interval. The broadcast exists to make a change take effect quickly, not to make it
 * take effect at all.
 *
 * <p>Deliberately <em>not</em> gated on {@code gateway.redis.enabled}: that switch decides whether the
 * <em>rate limiters</em> use Redis. The control plane's channel is a separate concern, and gating it on the
 * limiter switch would mean an operator who disabled Redis rate limiting silently lost live config
 * propagation for every replica — the reconciler would still catch up, five seconds later and without
 * anyone expecting the delay.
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
        if (template == null) {
            LOG.warn("no Redis client available; config version {} will only reach other replicas via the "
                    + "reconciler", version);
            return;
        }
        try {
            template.convertAndSend(CHANNEL, String.valueOf(version))
                    .block(Duration.ofMillis(Math.max(100, properties.timeoutMs())));
        } catch (RuntimeException e) {
            LOG.warn("could not broadcast config version {}; the reconciler will catch up: {}",
                    version, e.toString());
        }
    }
}
