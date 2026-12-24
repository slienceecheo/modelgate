package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import com.modelgate.ratelimit.RateLimiterProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two replicas, one real Redis channel.
 *
 * <p>The other {@code ConfigSyncTest} drives {@code onMessage} by hand with a null template — it proves the
 * subscriber's logic, not that the broadcast actually arrives. This one starts a real Redis, subscribes two
 * independent subscribers to {@code gateway:config}, publishes one version and waits for both holders to
 * change. It is the only test that exercises the publish → subscribe → reload path end to end.
 *
 * <p>Runs under {@code @Tag("redis")} like the other Redis tests (Docker Desktop must be up).
 *
 * <p>The test class opts out of {@code @JdbcTest}'s default transaction. The subscription callback runs on a
 * Lettuce event-loop thread and reads {@code currentVersion()} from the database; inside a test transaction it
 * would see none of the rows the test just inserted and apply version 0 instead. Production has no such
 * transaction — {@code ConfigService.publish} is deliberately auto-committed — so this is a property of the
 * test harness, not of the code under test.
 */
@JdbcTest
@org.springframework.transaction.annotation.Transactional(
        propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
@ContextConfiguration(classes = MultiReplicaConfigBroadcastTest.TestConfig.class)
@Import({ConfigVersionRepository.class, ConfigService.class})
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgmulti;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
@Tag("redis")
class MultiReplicaConfigBroadcastTest {

    @org.springframework.boot.autoconfigure.SpringBootApplication
    static class TestConfig {

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }
    }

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
        return new ConfigSubscriber(service, holder, template, RateLimiterProperties.disabled());
    }

    /**
     * The point of the whole control plane: one write, every replica converges. Two subscribers started
     * against the same Redis channel; one {@code publish} reaches both through the real pub/sub path.
     */
    @Test
    void onePublishReachesEverySubscribedReplica() {
        service.publish(snapshot(10), "v1", "tester");

        SnapshotHolder holderA = new SnapshotHolder(snapshot(1));
        SnapshotHolder holderB = new SnapshotHolder(snapshot(1));
        ConfigSubscriber replicaA = subscriber(holderA);
        ConfigSubscriber replicaB = subscriber(holderB);
        replicaA.start();
        replicaB.start();
        try {
            // Give the subscriptions a moment to establish before publishing; a message published before
            // SUBSCRIBE is simply missed, which is what the reconciler exists to cover.
            pause(500);

            int version = service.publish(snapshot(77), "v2", "tester");
            // What ConfigBroadcaster.publish does: name the new version on the channel every replica listens
            // to. (The broadcaster is a thin try/catch around this one call.)
            template.convertAndSend(ConfigBroadcaster.CHANNEL, String.valueOf(version)).block();

            await(() -> holderA.current().rateLimits().get(0).limit() == 77,
                    "replica A never applied the published version");
            await(() -> holderB.current().rateLimits().get(0).limit() == 77,
                    "replica B never applied the published version");
            assertEquals(version, replicaA.appliedVersion());
            assertEquals(version, replicaB.appliedVersion());
        } finally {
            replicaA.stop();
            replicaB.stop();
        }
    }

    /**
     * A replica that subscribes *after* the publish has missed the message — the reconciler is what saves it.
     * This is the lost-broadcast path, exercised over a real channel rather than by calling {@code onMessage}.
     */
    @Test
    void aReplicaThatMissedTheBroadcastIsCaughtByTheReconciler() {
        service.publish(snapshot(10), "v1", "tester");
        int version = service.publish(snapshot(55), "v2", "tester");

        SnapshotHolder holder = new SnapshotHolder(snapshot(1));
        ConfigSubscriber replica = subscriber(holder);
        ConfigReconciler reconciler = new ConfigReconciler(service, replica);
        replica.start();
        try {
            // Started after the publish, so it never saw the message.
            reconciler.reconcileOnce();
            await(() -> holder.current().rateLimits().get(0).limit() == 55,
                    "the reconciler did not bring a late replica up to date");
            assertEquals(version, replica.appliedVersion());
        } finally {
            replica.stop();
        }
    }

    private static void pause(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void await(java.util.function.BooleanSupplier condition, String message) {
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            pause(50);
        }
        assertTrue(condition.getAsBoolean(), message);
    }
}
