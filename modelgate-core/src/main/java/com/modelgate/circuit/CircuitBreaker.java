package com.modelgate.circuit;

/**
 * One instance's breaker. Three methods change state — {@link #tryAcquire()}, {@link #onSuccess(long)} and
 * {@link #onFailure(Throwable)} — and {@link #snapshot()} is strictly read-only.
 */
public interface CircuitBreaker {

    /** Ask to send a request. False means the breaker refuses it right now. */
    boolean tryAcquire();

    /** The request got a usable answer; latency is the time the upstream took. */
    void onSuccess(long latencyNanos);

    /** The request failed against the upstream. */
    void onFailure(Throwable cause);

    /** Read-only view. Never migrates state and never takes the probe slot. */
    CircuitSnapshot snapshot();

    /**
     * Hand back a permit acquired by {@link #tryAcquire()} that will not be used after all — the request
     * failed before it reached the upstream (encoding error, interruption), so the probe slot must not stay
     * occupied. A default no-op keeps existing implementations valid.
     */
    default void release() {
    }

    /**
     * Whether this breaker is currently in HALF_OPEN with a probe in flight. Callers use it to decide whether a
     * permit they hold is a probe permit that must be settled explicitly.
     */
    default boolean isHalfOpen() {
        return false;
    }
}
