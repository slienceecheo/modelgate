package com.modelgate.circuit;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CircuitSnapshotTest {

    @Test
    void openCircuitDoesNotPermitTraffic() {
        CircuitSnapshot snapshot = new CircuitSnapshot(
                CircuitState.OPEN, 0.75, 40, 30, "boom", 1_000L);

        assertFalse(snapshot.permitsTraffic());
    }

    @Test
    void closedAndHalfOpenPermitTraffic() {
        assertTrue(new CircuitSnapshot(CircuitState.CLOSED, 0, 0, 0, null, 0).permitsTraffic());
        assertTrue(new CircuitSnapshot(CircuitState.HALF_OPEN, 1.0, 10, 10, "x", 0).permitsTraffic());
    }
}
