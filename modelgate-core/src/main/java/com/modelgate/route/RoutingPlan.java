package com.modelgate.route;

import com.modelgate.spi.InstanceView;

import java.util.List;

/**
 * What one model alias resolves to: the protocol to speak and the endpoints that can speak it.
 */
public record RoutingPlan(String adapterType, List<InstanceView> candidates) {

    public RoutingPlan {
        candidates = candidates == null ? List.of() : List.copyOf(candidates);
    }
}
