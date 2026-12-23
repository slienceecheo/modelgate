package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StaticCircuitBreakerProbeTest {

    private final AtomicLong clock = new AtomicLong(0L);

    private StaticCircuitBreaker openedBreaker() {
        StaticCircuitBreaker b = new StaticCircuitBreaker(
                "a", 1_000L, 10, 20, 0.5, 2_000L, 500L, clock::get);
        for (int i = 0; i < 20; i++) {
            b.tryAcquire();
            b.onFailure(new RuntimeException("upstream"));
        }
        clock.addAndGet(2_000L);
        return b;
    }

    @Test
    void onlyOneConcurrentProbeIsAdmitted() {
        StaticCircuitBreaker b = openedBreaker();
        AtomicInteger admitted = new AtomicInteger();

        IntStream.range(0, 32).parallel().forEach(i -> {
            if (b.tryAcquire()) {
                admitted.incrementAndGet();
            }
        });

        assertEquals(1, admitted.get());
    }

    @Test
    void probeSlotIsReleasedAfterProbeTimeout() {
        StaticCircuitBreaker b = openedBreaker();
        assertTrue(b.tryAcquire());
        assertFalse(b.tryAcquire());

        clock.addAndGet(500L);

        assertTrue(b.tryAcquire());
    }

    @Test
    void successReleasesTheSlotForTheNextOpenCycle() {
        StaticCircuitBreaker b = openedBreaker();
        assertTrue(b.tryAcquire());
        b.onSuccess(1L);

        for (int i = 0; i < 20; i++) {
            b.tryAcquire();
            b.onFailure(new RuntimeException("again"));
        }
        clock.addAndGet(2_000L);

        assertTrue(b.tryAcquire());
    }

    @Test
    void releaseReturnsAnUnusedProbePermit() {
        StaticCircuitBreaker b = openedBreaker();
        assertTrue(b.tryAcquire());

        b.release();

        assertTrue(b.tryAcquire());
    }
}
