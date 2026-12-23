package com.modelgate.route;

import com.modelgate.spi.InstanceView;

import java.util.List;

/**
 * What one model alias resolves to: the protocol to speak, the endpoints that can speak it, and the balancing
 * policy to pick among them.
 */
public record RoutingPlan(String adapterType, List<InstanceView> candidates, String loadBalancer) {

    public RoutingPlan(String adapterType, List<InstanceView> candidates) {
        this(adapterType, candidates, "swrr");
    }

    public RoutingPlan {
        candidates = candidates == null ? List.of() : List.copyOf(candidates);
        loadBalancer = loadBalancer == null || loadBalancer.isBlank() ? "swrr" : loadBalancer;
    }
}
