package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StaticCircuitBreakerTest {

    private final AtomicLong clock = new AtomicLong(0L);

    private StaticCircuitBreaker breaker() {
        return new StaticCircuitBreaker("a", 1_000L, 10, 20, 0.5, 2_000L, 500L, clock::get);
    }

    private static void fail(StaticCircuitBreaker b, int times) {
        for (int i = 0; i < times; i++) {
            b.tryAcquire();
            b.onFailure(new RuntimeException("upstream"));
        }
    }

    private static void succeed(StaticCircuitBreaker b, int times) {
        for (int i = 0; i < times; i++) {
            b.tryAcquire();
            b.onSuccess(1L);
        }
    }

    @Test
    void startsClosedAndPermitsTraffic() {
        StaticCircuitBreaker b = breaker();
        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertTrue(b.tryAcquire());
    }

    @Test
    void doesNotOpenBelowMinimumRequestVolume() {
        StaticCircuitBreaker b = breaker();
        fail(b, 10);

        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(1.0, b.snapshot().failureRate(), 1e-9);
        assertTrue(b.tryAcquire());
    }

    @Test
    void holdsBelowFailureRateThresholdEvenAtHighVolume() {
        StaticCircuitBreaker b = breaker();
        succeed(b, 15);
        fail(b, 5);

        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(0.25, b.snapshot().failureRate(), 1e-9);
    }

    @Test
    void opensWhenVolumeAndRateBothCrossTheirThresholds() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);

        assertEquals(CircuitState.OPEN, b.snapshot().state());
        assertFalse(b.tryAcquire());
    }

    @Test
    void aHighSuccessVolumeKeepsTheRateLowEvenWithAFailureStreak() {
        StaticCircuitBreaker b = breaker();
        succeed(b, 100);
        fail(b, 20);

        // 120 requests in the window, 20 of them failed: 16.7% is under the 50% threshold. A breaker that
        // counted consecutive failures would have tripped here after 100 healthy calls; that is the exact
        // behaviour this design rejects (see the class Javadoc).
        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(20.0 / 120.0, b.snapshot().failureRate(), 1e-9);
    }

    @Test
    void successesLeavingTheWindowLetTheRemainingFailuresDominate() {
        StaticCircuitBreaker b = breaker();
        succeed(b, 100);
        clock.addAndGet(1_100L);
        fail(b, 20);

        assertEquals(CircuitState.OPEN, b.snapshot().state());
    }

    @Test
    void successInClosedStateDoesNotClearTheWindow() {
        StaticCircuitBreaker b = breaker();
        fail(b, 10);
        succeed(b, 1);

        assertEquals(11, b.snapshot().windowRequests());
        assertEquals(10, b.snapshot().windowFailures());
    }

    @Test
    void movesToHalfOpenAfterOpenTimeout() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        assertEquals(CircuitState.OPEN, b.snapshot().state());

        clock.addAndGet(2_000L);
        assertTrue(b.tryAcquire());
        assertEquals(CircuitState.HALF_OPEN, b.snapshot().state());
    }

    @Test
    void halfOpenSuccessClosesAndClearsTheWindow() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        clock.addAndGet(2_000L);
        assertTrue(b.tryAcquire());

        b.onSuccess(1L);

        assertEquals(CircuitState.CLOSED, b.snapshot().state());
        assertEquals(0, b.snapshot().windowRequests());
    }

    @Test
    void halfOpenFailureReopensImmediately() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        clock.addAndGet(2_000L);
        assertTrue(b.tryAcquire());

        b.onFailure(new RuntimeException("still broken"));

        assertEquals(CircuitState.OPEN, b.snapshot().state());
        assertEquals("still broken", b.snapshot().lastFailureReason());
    }

    @Test
    void snapshotIsReadOnlyAndDoesNotConsumeTheProbe() {
        StaticCircuitBreaker b = breaker();
        fail(b, 20);
        clock.addAndGet(2_000L);
        assertEquals(CircuitState.OPEN, b.snapshot().state());

        assertTrue(b.snapshot().state() == CircuitState.OPEN);
        assertTrue(b.tryAcquire());
        assertEquals(CircuitState.HALF_OPEN, b.snapshot().state());
    }
}
