package com.modelgate.circuit;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

/**
 * A circuit breaker that trips on the failure <em>rate</em> over a sliding window, not on a streak of
 * consecutive failures.
 *
 * <p>Why the distinction matters: with consecutive-failure counting, ten thousand healthy calls followed by
 * five failures opens the breaker on a 0.05% error rate. With a rate, those 10,005 calls sit at 5/10005 and
 * the breaker stays closed — which is the behaviour a real dependency expects. A failed call is only ever
 * counted against the window that also holds the successes around it.
 *
 * <p>Three conditions guard the trip, and all must hold: the window holds at least {@code minRequests}
 * requests (so a couple of early failures cannot trip it), the failure rate reaches {@code failureRate}, and
 * the breaker is closed. In HALF_OPEN a single probe is admitted; success closes the breaker and clears the
 * window, failure reopens it immediately. The probe slot is released by either outcome, by an explicit
 * {@link #release()}, or by {@code probeTimeoutMillis} elapsing — without that last one a probe that hung on a
 * half-open TCP connection would stall the breaker forever.
 *
 * <p>State lives in atomics and transitions are CAS loops, so no caller blocks on a mutex.
 */
public final class StaticCircuitBreaker implements CircuitBreaker {

    private final String instanceId;
    private final int minRequests;
    private final double failureRate;
    private final long openMillis;
    private final long probeTimeoutMillis;
    private final LongSupplier clock;
    private final FailureWindow window;

    private final AtomicReference<CircuitState> state = new AtomicReference<>(CircuitState.CLOSED);
    private final AtomicBoolean probeInFlight = new AtomicBoolean(false);
    private final AtomicLong probeStartedAt = new AtomicLong(0L);
    private final AtomicLong openedAt = new AtomicLong(0L);
    private final AtomicReference<String> lastFailureReason = new AtomicReference<>(null);

    public StaticCircuitBreaker(String instanceId, long windowMillis, int bucketCount, int minRequests,
            double failureRate, long openMillis, long probeTimeoutMillis, LongSupplier clock) {
        this.instanceId = instanceId;
        this.minRequests = minRequests;
        this.failureRate = failureRate;
        this.openMillis = openMillis;
        this.probeTimeoutMillis = probeTimeoutMillis;
        this.clock = clock;
        this.window = new FailureWindow(windowMillis, bucketCount, clock);
    }

    @Override
    public boolean tryAcquire() {
        long now = clock.getAsLong();
        while (true) {
            CircuitState current = state.get();
            switch (current) {
                case CLOSED:
                    return true;
                case OPEN:
                    if (now - openedAt.get() < openMillis) {
                        return false;
                    }
                    if (state.compareAndSet(CircuitState.OPEN, CircuitState.HALF_OPEN)) {
                        probeStartedAt.set(now);
                        probeInFlight.set(true);
                        return true;
                    }
                    break;
                case HALF_OPEN:
                    if (probeInFlight.compareAndSet(false, true)) {
                        probeStartedAt.set(now);
                        return true;
                    }
                    if (now - probeStartedAt.get() >= probeTimeoutMillis) {
                        // The previous probe never reported back; let this caller take over.
                        probeStartedAt.set(now);
                        return true;
                    }
                    return false;
                default:
                    return true;
            }
        }
    }

    @Override
    public void onSuccess(long latencyNanos) {
        long now = clock.getAsLong();
        if (state.get() == CircuitState.HALF_OPEN) {
            probeInFlight.set(false);
            if (state.compareAndSet(CircuitState.HALF_OPEN, CircuitState.CLOSED)) {
                window.reset();
                openedAt.set(0L);
            }
            return;
        }
        // CLOSED: recorded so the denominator reflects real traffic. A success must NOT erase the failures
        // already in the window — that would turn a rate breaker back into a streak counter.
        window.record(false, now);
    }

    @Override
    public void onFailure(Throwable cause) {
        long now = clock.getAsLong();
        lastFailureReason.set(cause == null ? "unknown" : String.valueOf(cause.getMessage()));
        window.record(true, now);

        CircuitState current = state.get();
        if (current == CircuitState.HALF_OPEN) {
            probeInFlight.set(false);
            if (state.compareAndSet(CircuitState.HALF_OPEN, CircuitState.OPEN)) {
                openedAt.set(now);
            }
            return;
        }
        if (current == CircuitState.OPEN) {
            return;
        }
        if (window.requests(now) >= minRequests && window.failureRate(now) >= failureRate) {
            if (state.compareAndSet(CircuitState.CLOSED, CircuitState.OPEN)) {
                openedAt.set(now);
            }
        }
    }

    @Override
    public CircuitSnapshot snapshot() {
        long now = clock.getAsLong();
        return new CircuitSnapshot(
                state.get(),
                window.failureRate(now),
                window.requests(now),
                window.failures(now),
                lastFailureReason.get(),
                openedAt.get());
    }

    @Override
    public void release() {
        if (state.get() == CircuitState.HALF_OPEN) {
            probeInFlight.compareAndSet(true, false);
        }
    }

    @Override
    public boolean isHalfOpen() {
        return state.get() == CircuitState.HALF_OPEN && probeInFlight.get();
    }

    public String instanceId() {
        return instanceId;
    }
}
