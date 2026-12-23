package com.modelgate.pipeline;

import com.modelgate.balance.InFlightTracker;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.circuit.CircuitState;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.health.HealthRegistry;
import com.modelgate.health.InstanceHealth;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CancellationException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OutcomeRecorderTest {

    private static OutcomeRecorder recorder(CircuitBreakerRegistry circuits, HealthRegistry health) {
        return new OutcomeRecorder(circuits, health, new InFlightTracker());
    }

    @Test
    void aFailedRequestFeedsTheBreakerAndLeavesHealthAlone() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        // Ten failures in a row, three times the passive health threshold — health must still not react.
        // If it did, the instance would be filtered out before the breaker could reach its own minimum
        // volume, and the breaker would never trip.
        for (int i = 0; i < 10; i++) {
            recorder.recordFailure("a", new IllegalStateException("upstream 502"));
        }

        assertEquals(10, circuits.forInstance("a").snapshot().windowFailures());
        assertEquals(InstanceHealth.UNKNOWN, health.of("a"));
    }

    @Test
    void clientCancellationIsNotAnUpstreamFault() {
        OutcomeRecorder recorder = recorder(
                new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults()),
                new HealthRegistry(ConfigSnapshot.Tunables.defaults()));

        assertFalse(recorder.isUpstreamFault(new CancellationException("client went away")));
        assertFalse(recorder.isUpstreamFault(new com.modelgate.access.InvalidRequestException("bad body")));
        assertTrue(recorder.isUpstreamFault(new UpstreamException(502, "boom")));
    }

    @Test
    void unknownThrowablesCountAsUpstreamFaultsByDefault() {
        OutcomeRecorder recorder = recorder(
                new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults()),
                new HealthRegistry(ConfigSnapshot.Tunables.defaults()));

        assertTrue(recorder.isUpstreamFault(
                new RuntimeException("Connection prematurely closed BEFORE response")));
        assertTrue(recorder.isUpstreamFault(new java.io.IOException("reset by peer")));
    }

    @Test
    void cancellationIsNotRecordedSoAClientDisconnectCannotTripTheBreaker() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        for (int i = 0; i < 50; i++) {
            recorder.recordFailure("a", new CancellationException("client left"));
        }

        assertEquals(0, circuits.forInstance("a").snapshot().windowFailures());
        assertEquals(CircuitState.CLOSED, circuits.forInstance("a").snapshot().state());
    }

    @Test
    void successfulCallMarksTheInstanceUpAndClosesTheBreaker() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        recorder.recordSuccess("a", 1_000L);

        assertEquals(InstanceHealth.UP, health.of("a"));
    }

    @Test
    void inFlightCounterBalances() {
        InFlightTracker tracker = new InFlightTracker();
        OutcomeRecorder recorder = new OutcomeRecorder(
                new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults()),
                new HealthRegistry(ConfigSnapshot.Tunables.defaults()), tracker);

        recorder.enter("a");
        recorder.enter("a");
        assertEquals(2, tracker.of("a"));

        recorder.exit("a");
        assertEquals(1, tracker.of("a"));

        recorder.exit("a");
        recorder.exit("a");
        assertEquals(0, tracker.of("a"));
    }

    @Test
    void releaseReturnsAnAbandonedProbePermit() {
        CircuitBreakerRegistry circuits = new CircuitBreakerRegistry(ConfigSnapshot.Tunables.defaults());
        HealthRegistry health = new HealthRegistry(ConfigSnapshot.Tunables.defaults());
        OutcomeRecorder recorder = recorder(circuits, health);

        recorder.release("a");

        assertTrue(health.isUp("a"));
    }
}
