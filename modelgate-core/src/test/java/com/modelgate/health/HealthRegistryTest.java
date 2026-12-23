package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HealthRegistryTest {

    private HealthRegistry registry() {
        return new HealthRegistry(ConfigSnapshot.Tunables.defaults());
    }

    @Test
    void neverProbedCountsAsUp() {
        HealthRegistry r = registry();
        assertEquals(InstanceHealth.UNKNOWN, r.of("a"));
        assertTrue(r.isUp("a"));
    }

    @Test
    void consecutiveFailuresFlipToDownAtTheThreshold() {
        HealthRegistry r = registry();
        int threshold = ConfigSnapshot.Tunables.defaults().healthFailureThreshold();

        for (int i = 0; i < threshold - 1; i++) {
            r.recordFailure("a");
        }
        assertTrue(r.isUp("a"));

        r.recordFailure("a");

        assertEquals(InstanceHealth.DOWN, r.of("a"));
        assertFalse(r.isUp("a"));
    }

    @Test
    void aSingleSuccessRestoresTheInstance() {
        HealthRegistry r = registry();
        for (int i = 0; i < 10; i++) {
            r.recordFailure("a");
        }
        assertFalse(r.isUp("a"));

        r.recordSuccess("a");

        assertEquals(InstanceHealth.UP, r.of("a"));
    }

    @Test
    void probeResultOverridesThePassiveCounter() {
        HealthRegistry r = registry();
        r.markProbe("a", false);
        assertFalse(r.isUp("a"));

        r.markProbe("a", true);
        assertTrue(r.isUp("a"));
    }

    @Test
    void reconcileDropsVanishedInstances() {
        HealthRegistry r = registry();
        r.recordFailure("old");

        r.reconcile(List.of("a"));

        assertTrue(r.snapshot().containsKey("a"));
        assertFalse(r.snapshot().containsKey("old"));
    }

    @Test
    void reconcileKeepsAnExistingDownState() {
        HealthRegistry r = registry();
        for (int i = 0; i < 10; i++) {
            r.recordFailure("a");
        }

        r.reconcile(List.of("a"));

        assertFalse(r.isUp("a"));
    }
}
