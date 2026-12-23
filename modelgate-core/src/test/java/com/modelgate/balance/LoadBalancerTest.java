package com.modelgate.balance;

import com.modelgate.spi.InstanceView;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LoadBalancerTest {

    /**
     * A hash with real avalanche. The test cannot use {@code String::hashCode}: for keys that differ only in a
     * trailing character ("user-7|a" vs "user-7|b") it produces adjacent integers, so the smallest score lands
     * on the same endpoint for every key and the affinity test would pass for the wrong reason.
     */
    private static int mix(String value) {
        int h = value.hashCode();
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        h ^= h >>> 16;
        return h;
    }

    private static InstanceView view(String name, int weight) {
        return new InstanceView(name, "svc", "http://" + name, "m", weight, true, Map.of());
    }

    @Test
    void smoothWeightedRoundRobinFollowsTheWeightRatio() {
        SmoothWeightedRoundRobin lb = new SmoothWeightedRoundRobin();
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 3));

        List<String> picks = IntStream.range(0, 40)
                .mapToObj(i -> lb.pick(candidates, null).name())
                .toList();

        long bCount = picks.stream().filter("b"::equals).count();
        assertEquals(30, bCount);
        assertEquals(10, picks.size() - bCount);
    }

    @Test
    void smoothWeightedRoundRobinInterleavesRatherThanBursting() {
        SmoothWeightedRoundRobin lb = new SmoothWeightedRoundRobin();
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 3));

        List<String> picks = IntStream.range(0, 4)
                .mapToObj(i -> lb.pick(candidates, null).name())
                .toList();

        assertEquals(List.of("b", "a", "b", "b"), picks);
    }

    @Test
    void leastInFlightPrefersTheIdleInstance() {
        InFlightTracker tracker = new InFlightTracker();
        LeastInFlight lb = new LeastInFlight(tracker);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1));

        tracker.enter("a");
        tracker.enter("a");
        tracker.enter("b");

        assertEquals("b", lb.pick(candidates, null).name());
    }

    @Test
    void leastInFlightBreaksTiesByWeightThenOrder() {
        LeastInFlight lb = new LeastInFlight(new InFlightTracker());
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 5));

        assertEquals("b", lb.pick(candidates, null).name());
    }

    @Test
    void rendezvousIsStableForTheSameKey() {
        RendezvousAffinity lb = new RendezvousAffinity(LoadBalancerTest::mix);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1), view("c", 1));

        String first = lb.pick(candidates, "user-42").name();
        for (int i = 0; i < 20; i++) {
            assertEquals(first, lb.pick(candidates, "user-42").name());
        }
    }

    @Test
    void rendezvousSpreadsKeysAcrossCandidates() {
        RendezvousAffinity lb = new RendezvousAffinity(LoadBalancerTest::mix);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1), view("c", 1));

        long distinct = IntStream.range(0, 300)
                .mapToObj(i -> lb.pick(candidates, "user-" + i).name())
                .distinct()
                .count();

        assertEquals(3, distinct);
    }

    @Test
    void rendezvousFallsBackToRoundRobinWithoutAKey() {
        RendezvousAffinity lb = new RendezvousAffinity(LoadBalancerTest::mix);
        List<InstanceView> candidates = List.of(view("a", 1), view("b", 1));

        assertNotNull(lb.pick(candidates, null).name());
    }

    @Test
    void emptyCandidatesAreRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new SmoothWeightedRoundRobin().pick(List.of(), null));
    }
}
