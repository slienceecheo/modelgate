package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HealthProbeSchedulerTest {

    private static SnapshotHolder holder(boolean enabled) {
        ConfigSnapshot snapshot = new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, enabled, "/health", Map.of()),
                        new ConfigSnapshot.InstanceDef("b", "svc", "http://b", "m", 1, true, "/health", Map.of())),
                List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults());
        return new SnapshotHolder(snapshot);
    }

    @Test
    void probeOnceUpdatesRegistryForEachEnabledInstance() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        HealthProbe probe = instance -> Mono.just(!"a".equals(instance.name()));
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                holder(true), registry, probe, ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        assertFalse(registry.isUp("a"));
        assertTrue(registry.isUp("b"));
    }

    @Test
    void disabledInstancesAreNotProbed() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        HealthProbe probe = instance -> Mono.just(false);
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                holder(false), registry, probe, ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        assertEquals(InstanceHealth.UNKNOWN, registry.of("a"));
        assertFalse(registry.isUp("b"));
    }

    @Test
    void aFailingProbeCountsAsDownWithoutBreakingTheCycle() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        HealthProbe probe = instance -> Mono.error(new IllegalStateException("connect refused"));
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                holder(true), registry, probe, ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        assertFalse(registry.isUp("a"));
        assertFalse(registry.isUp("b"));
    }

    @Test
    void instancesWithoutAHealthPathAreSkippedEntirely() {
        HealthRegistry registry = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (int i = 0; i < 10; i++) {
            registry.recordFailure("a");
        }
        assertFalse(registry.isUp("a"));

        ConfigSnapshot snapshot = new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 1, true, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("m", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults());
        HealthProbeScheduler scheduler = new HealthProbeScheduler(
                new SnapshotHolder(snapshot), registry, instance -> Mono.just(true),
                ConfigSnapshot.Tunables.defaults());

        StepVerifier.create(scheduler.probeOnce()).verifyComplete();

        // A probe that reports "healthy" for an instance with no health path would resurrect it every cycle,
        // making passive health meaningless. Such instances must produce no probe verdict at all.
        assertFalse(registry.isUp("a"));
    }
}
