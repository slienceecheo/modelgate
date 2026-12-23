package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.ratelimit.RateLimiterProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = ConfigSyncTest.TestConfig.class)
@Import({ConfigVersionRepository.class, ConfigService.class})
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgsync;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class ConfigSyncTest {

    @org.springframework.boot.autoconfigure.SpringBootApplication
    static class TestConfig {

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }
    }

    @Autowired
    ConfigService service;

    private static ConfigSnapshot snapshot(long limit) {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, true, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("alias", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults(),
                List.of(new RateLimitRule("instance", "a", "sliding-window", limit, 1_000, 0)));
    }

    private ConfigSubscriber subscriber(SnapshotHolder holder) {
        return new ConfigSubscriber(service, holder, (ReactiveStringRedisTemplate) null,
                RateLimiterProperties.disabled());
    }

    @Test
    void subscriberAppliesNewVersion() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = subscriber(holder);

        service.publish(snapshot(99), "v2", "tester");
        subscriber.onMessage("2");

        assertEquals(99, holder.current().rateLimits().get(0).limit());
        assertEquals(2, subscriber.appliedVersion());
    }

    @Test
    void subscriberIgnoresStaleAndDuplicateNotifications() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = subscriber(holder);
        subscriber.onMessage("1");

        service.publish(snapshot(99), "v2", "tester");
        subscriber.onMessage("1");

        assertEquals(10, holder.current().rateLimits().get(0).limit(),
                "an older notification must not pull the holder backwards");
    }

    @Test
    void reconcilerCatchesUpWhenBroadcastIsLost() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = subscriber(holder);
        ConfigReconciler reconciler = new ConfigReconciler(service, subscriber);

        service.publish(snapshot(77), "v2", "tester");
        reconciler.reconcileOnce();

        assertEquals(77, holder.current().rateLimits().get(0).limit());
    }

    @Test
    void reconcilerIsANoOpWhenNothingChanged() {
        service.publish(snapshot(10), "v1", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber subscriber = subscriber(holder);
        ConfigReconciler reconciler = new ConfigReconciler(service, subscriber);
        subscriber.onMessage("1");
        int before = subscriber.appliedVersion();

        reconciler.reconcileOnce();

        assertEquals(before, subscriber.appliedVersion());
        assertEquals(10, holder.current().rateLimits().get(0).limit());
    }
}
