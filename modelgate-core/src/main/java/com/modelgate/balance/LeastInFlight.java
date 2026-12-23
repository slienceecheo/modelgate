package com.modelgate.balance;

import com.modelgate.spi.InstanceView;

import java.util.Comparator;
import java.util.List;

/**
 * Pick the endpoint with the fewest requests in flight. Ties go to the heavier weight, then to configuration
 * order — the comparator is stable, so a healthy pick is never arbitrary.
 */
public class LeastInFlight implements LoadBalancer {

    private final InFlightTracker tracker;

    public LeastInFlight(InFlightTracker tracker) {
        this.tracker = tracker;
    }

    @Override
    public String name() {
        return "least-in-flight";
    }

    @Override
    public InstanceView pick(List<InstanceView> candidates, String affinityKey) {
        if (candidates == null || candidates.isEmpty()) {
            throw new IllegalArgumentException("candidates must not be empty");
        }
        return candidates.stream()
                .min(Comparator.comparingInt((InstanceView c) -> tracker.of(c.name()))
                        .thenComparing(Comparator.comparingInt(InstanceView::weight).reversed()))
                .orElse(candidates.get(0));
    }
}
