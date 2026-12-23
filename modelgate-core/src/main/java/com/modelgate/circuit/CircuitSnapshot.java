package com.modelgate.circuit;

/**
 * A point-in-time view of one breaker. Reading it never changes anything: it does not migrate an expired OPEN
 * breaker to HALF_OPEN and it does not consume the probe slot. Callers that only need to decide whether an
 * instance is worth considering use {@link #permitsTraffic()}; a caller about to send a request calls
 * {@link CircuitBreaker#tryAcquire()} instead, because that is the call that can hand out the probe permit.
 *
 * @param state             current lifecycle state
 * @param failureRate       failures / requests over the sliding window, 0.0 when the window is empty
 * @param windowRequests    requests recorded in the window
 * @param windowFailures    failures recorded in the window
 * @param lastFailureReason message of the most recent failure, null if none has been recorded
 * @param openedAtMillis    epoch millis when the breaker last opened, 0 if it has never opened
 */
public record CircuitSnapshot(
        CircuitState state,
        double failureRate,
        int windowRequests,
        int windowFailures,
        String lastFailureReason,
        long openedAtMillis) {

    public boolean permitsTraffic() {
        return state != CircuitState.OPEN;
    }
}
