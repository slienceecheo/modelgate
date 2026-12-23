package com.modelgate.circuit;

/** Where a breaker sits in its lifecycle. The declaration order is fixed; tests assert on it. */
public enum CircuitState {

    /** Normal operation: every request is admitted and its outcome feeds the failure window. */
    CLOSED,

    /** Failing: requests are rejected until the open timeout elapses. */
    OPEN,

    /** Recovering: a single probe request is let through to test the water. */
    HALF_OPEN
}
