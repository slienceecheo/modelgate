package com.modelgate.pipeline;

import com.modelgate.access.InvalidRequestException;
import com.modelgate.balance.InFlightTracker;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.health.HealthRegistry;
import com.modelgate.route.ModelNotFoundException;
import com.modelgate.route.NoAvailableInstanceException;
import org.springframework.stereotype.Component;

import java.util.concurrent.CancellationException;

/**
 * Where the result of an upstream call is written back: the instance's breaker, its health record and the
 * in-flight counter.
 *
 * <p>Which failures count is a blacklist rather than a whitelist, and that detail matters. A stream cut
 * mid-flight surfaces as a plain {@code RuntimeException} (Reactor Netty's {@code PrematureCloseException}),
 * so a whitelist of "known transport errors" would silently drop it and a stream failure would never reach the
 * breaker. Everything counts except the cases where the upstream is demonstrably not at fault: the client went
 * away, or this gateway rejected the request itself.
 */
@Component
public class OutcomeRecorder {

    private final CircuitBreakerRegistry circuits;
    private final HealthRegistry health;
    private final InFlightTracker inFlight;

    public OutcomeRecorder(CircuitBreakerRegistry circuits, HealthRegistry health, InFlightTracker inFlight) {
        this.circuits = circuits;
        this.health = health;
        this.inFlight = inFlight;
    }

    public void recordSuccess(String instanceName, long latencyNanos) {
        circuits.forInstance(instanceName).onSuccess(latencyNanos);
        health.recordSuccess(instanceName);
    }

    public void recordFailure(String instanceName, Throwable cause) {
        if (!isUpstreamFault(cause)) {
            return;
        }
        // Only the breaker reacts to a failed request. Health is deliberately left alone: its passive counter
        // would otherwise mark the instance DOWN after a handful of failures and remove it from the candidate
        // list before the breaker ever collects enough requests to reach its own minimum volume — the breaker
        // would then never trip, and the instance would be excluded by a different mechanism than the one the
        // operator configured. Health answers "is this endpoint reachable", and that is what the active probe
        // is for.
        circuits.forInstance(instanceName).onFailure(cause);
    }

    /** The attempt was abandoned before reaching the upstream; hand back its probe permit, record no verdict. */
    public void release(String instanceName) {
        circuits.forInstance(instanceName).release();
    }

    public void enter(String instanceName) {
        inFlight.enter(instanceName);
    }

    public void exit(String instanceName) {
        inFlight.exit(instanceName);
    }

    public boolean isUpstreamFault(Throwable throwable) {
        return !(throwable instanceof CancellationException
                || throwable instanceof InvalidRequestException
                || throwable instanceof ModelNotFoundException
                || throwable instanceof NoAvailableInstanceException);
    }
}
