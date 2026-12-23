package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

class FailureWindowTest {

    private final AtomicLong clock = new AtomicLong(1_000L);

    private FailureWindow window() {
        return new FailureWindow(1_000L, 10, clock::get);
    }

    @Test
    void emptyWindowHasZeroRate() {
        assertEquals(0.0, window().failureRate(clock.get()));
    }

    @Test
    void countsRequestsAndFailures() {
        FailureWindow w = window();
        w.record(false, clock.get());
        w.record(false, clock.get());
        w.record(true, clock.get());

        assertEquals(3, w.requests(clock.get()));
        assertEquals(1, w.failures(clock.get()));
        assertEquals(1.0 / 3.0, w.failureRate(clock.get()), 1e-9);
    }

    @Test
    void bucketsOlderThanTheWindowAreDropped() {
        FailureWindow w = window();
        for (int i = 0; i < 10; i++) {
            w.record(true, clock.get());
        }
        assertEquals(1.0, w.failureRate(clock.get()), 1e-9);

        clock.addAndGet(1_100L);

        assertEquals(0, w.requests(clock.get()));
        assertEquals(0.0, w.failureRate(clock.get()), 1e-9);
    }

    @Test
    void keepsOnlyTheSlidingPortionWhenTimeAdvancesPartially() {
        FailureWindow w = window();
        for (int i = 0; i < 10; i++) {
            w.record(true, clock.get());
        }
        clock.addAndGet(500L);
        for (int i = 0; i < 10; i++) {
            w.record(false, clock.get());
        }

        assertEquals(20, w.requests(clock.get()));
        assertEquals(0.5, w.failureRate(clock.get()), 1e-9);

        clock.addAndGet(600L);

        assertEquals(10, w.requests(clock.get()));
        assertEquals(0.0, w.failureRate(clock.get()), 1e-9);
    }

    @Test
    void neverExceedsBucketCountWhenClockJumpsFarAhead() {
        FailureWindow w = window();
        w.record(true, clock.get());
        clock.addAndGet(1_000_000L);
        w.record(false, clock.get());

        assertEquals(1, w.requests(clock.get()));
        assertEquals(0, w.failures(clock.get()), "the old failure must not survive a far clock jump");
        assertEquals(10, w.bucketCount());
    }
}
