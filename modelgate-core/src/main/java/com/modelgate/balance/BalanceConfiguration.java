package com.modelgate.balance;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/** The balancing policies this deployment offers, by configured name. */
@Configuration
public class BalanceConfiguration {

    @Bean
    public InFlightTracker inFlightTracker() {
        return new InFlightTracker();
    }

    @Bean
    public List<LoadBalancer> loadBalancers(InFlightTracker inFlightTracker) {
        return List.of(
                new SmoothWeightedRoundRobin(),
                new LeastInFlight(inFlightTracker),
                new RendezvousAffinity(BalanceConfiguration::avalanche));
    }

    /**
     * String#hashCode does not avalanche: keys that differ only in a trailing character produce adjacent
     * integers, and adjacent integers map to adjacent scores — so every such key pins to the same endpoint.
     * A murmur3 finalizer over the string hash is enough here and needs no dependency.
     */
    static int avalanche(String value) {
        int h = value.hashCode();
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        h ^= h >>> 16;
        return h;
    }
}
