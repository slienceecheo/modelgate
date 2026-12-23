package com.modelgate.route;

import com.modelgate.balance.SmoothWeightedRoundRobin;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.health.HealthRegistry;
import com.modelgate.spi.InstanceView;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CandidateSelectorTest {

    private static InstanceView view(String name) {
        return new InstanceView(name, "svc", "http://" + name, "m", 1, true, Map.of());
    }

    private static CandidateSelector selector(CircuitBreakerRegistry circuits, HealthRegistry health) {
        return new CandidateSelector(circuits, health, List.of(new SmoothWeightedRoundRobin()));
    }

    @Test
    void picksAmongHealthyClosedInstances() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        Selection picked = selector(circuits, health).select(plan, null);

        assertNotNull(picked.instance());
        assertFalse(picked.probePermit());
    }

    @Test
    void filtersOutDownInstances() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        health.markProbe("a", false);
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        for (int i = 0; i < 10; i++) {
            assertEquals("b", selector(circuits, health).select(plan, null).instance().name());
        }
    }

    @Test
    void filtersOutOpenCircuits() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (int i = 0; i < 30; i++) {
            circuits.forInstance("a").tryAcquire();
            circuits.forInstance("a").onFailure(new RuntimeException("x"));
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        for (int i = 0; i < 10; i++) {
            assertEquals("b", selector(circuits, health).select(plan, null).instance().name());
        }
    }

    @Test
    void allInstancesOpenYields503() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        for (String name : List.of("a", "b")) {
            for (int i = 0; i < 30; i++) {
                circuits.forInstance(name).tryAcquire();
                circuits.forInstance(name).onFailure(new RuntimeException("x"));
            }
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        assertThrows(NoAvailableInstanceException.class, () -> selector(circuits, health).select(plan, null));
    }

    @Test
    void unknownLoadBalancerNameFallsBackRatherThanFailing() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a")), "does-not-exist");

        assertNotNull(selector(circuits, health).select(plan, null).instance());
    }

    @Test
    void aClosedBreakerReturnsANonProbePermit() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a")), "swrr");

        Selection picked = selector(circuits, health).select(plan, null);

        assertTrue(picked.instance().name().equals("a"));
        assertFalse(picked.probePermit());
    }

    @Test
    void selectionAcquiresTheCircuitAndFlagsAProbeOnceTheOpenTimeoutElapses() throws Exception {
        ConfigSnapshot.Tunables fast = new ConfigSnapshot.Tunables(30_000, 60_000, 1_000, 20, 0.5,
                200, 2_000, 5_000, 3, 2);
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(fast);
        HealthRegistry health = new HealthRegistry(fast);
        for (int i = 0; i < 30; i++) {
            circuits.forInstance("a").tryAcquire();
            circuits.forInstance("a").onFailure(new RuntimeException("x"));
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a")), "swrr");

        // Still OPEN: filtered, so 503.
        assertThrows(NoAvailableInstanceException.class, () -> selector(circuits, health).select(plan, null));

        Thread.sleep(300);

        Selection picked = selector(circuits, health).select(plan, null);

        assertEquals("a", picked.instance().name());
        assertTrue(picked.probePermit(), "the first caller after the open timeout takes the probe");
    }

    @Test
    void aBusyHalfOpenProbeFallsThroughToAnotherCandidate() throws Exception {
        ConfigSnapshot.Tunables fast = new ConfigSnapshot.Tunables(30_000, 60_000, 1_000, 20, 0.5,
                200, 2_000, 5_000, 3, 2);
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(fast);
        HealthRegistry health = new HealthRegistry(fast);
        for (int i = 0; i < 30; i++) {
            circuits.forInstance("a").tryAcquire();
            circuits.forInstance("a").onFailure(new RuntimeException("x"));
        }
        RoutingPlan plan = new RoutingPlan("openai", List.of(view("a"), view("b")), "swrr");

        Thread.sleep(300);

        // Both calls in the same instant: the first takes a's probe, the second must land on b instead of
        // hanging on an occupied permit.
        Selection first = selector(circuits, health).select(plan, null);
        Selection second = selector(circuits, health).select(plan, null);

        assertNotEquals(first.instance().name(), second.instance().name());
    }
}
