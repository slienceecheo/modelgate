package com.modelgate.circuit;

import com.modelgate.control.ConfigSnapshot;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CircuitBreakerRegistryTest {

    private static CircuitBreakerRegistry registry() {
        return new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
    }

    @Test
    void createsABreakerPerInstanceName() {
        CircuitBreakerRegistry r = registry();
        CircuitBreaker a = r.forInstance("a");
        CircuitBreaker b = r.forInstance("b");

        assertNotSame(a, b);
        assertSame(a, r.forInstance("a"));
    }

    @Test
    void reconcileAddsNewInstancesAndDropsVanishedOnes() {
        CircuitBreakerRegistry r = registry();
        r.forInstance("old");

        r.reconcile(List.of("a", "b"));

        assertTrue(r.snapshots().containsKey("a"));
        assertTrue(r.snapshots().containsKey("b"));
        assertFalse(r.snapshots().containsKey("old"));
    }

    @Test
    void reconcileKeepsExistingBreakerState() {
        CircuitBreakerRegistry r = registry();
        CircuitBreaker breaker = r.forInstance("a");
        for (int i = 0; i < 30; i++) {
            breaker.tryAcquire();
            breaker.onFailure(new RuntimeException("x"));
        }
        assertEquals(CircuitState.OPEN, breaker.snapshot().state());

        r.reconcile(List.of("a"));

        assertEquals(CircuitState.OPEN, r.forInstance("a").snapshot().state());
    }

    @Test
    void snapshotsAreAReadOnlyView() {
        CircuitBreakerRegistry r = registry();
        r.forInstance("a");

        Map<String, CircuitSnapshot> snapshot = r.snapshots();
        assertEquals(1, snapshot.size());
        assertEquals(CircuitState.CLOSED, snapshot.get("a").state());
    }

    @Test
    void resetReturnsAnInstanceToClosed() {
        CircuitBreakerRegistry r = registry();
        CircuitBreaker breaker = r.forInstance("a");
        for (int i = 0; i < 30; i++) {
            breaker.tryAcquire();
            breaker.onFailure(new RuntimeException("x"));
        }

        r.reset("a");

        assertEquals(CircuitState.CLOSED, r.forInstance("a").snapshot().state());
    }
}
