package com.modelgate.balance;

import com.modelgate.spi.InstanceView;

import java.util.List;
import java.util.function.Function;

/**
 * Weighted rendezvous hashing: for a given affinity key every candidate gets a score and the highest score
 * wins. The same key always lands on the same endpoint, and removing one endpoint only moves the keys that
 * had been pinned to it — the property consistent hashing is chosen for.
 *
 * <p>The score is {@code -ln(u) / weight} with {@code u} derived from hash(key + "|" + name); a smaller score
 * wins. Because {@code u} does not depend on weight, a key pinned to a low-weight endpoint stays pinned to it;
 * weight only shifts the odds between candidates.
 *
 * <p>No affinity key means no affinity: the call falls back to round-robin so the load balancer still has an
 * answer.
 */
public class RendezvousAffinity implements LoadBalancer {

    /** 2^32, the size of the unsigned space the hash is mapped into. */
    private static final double HASH_SPACE = 4_294_967_296.0;

    private final Function<String, Integer> hash;
    private final SmoothWeightedRoundRobin fallback = new SmoothWeightedRoundRobin();

    public RendezvousAffinity(Function<String, Integer> hash) {
        this.hash = hash;
    }

    @Override
    public String name() {
        return "rendezvous";
    }

    @Override
    public InstanceView pick(List<InstanceView> candidates, String affinityKey) {
        if (candidates == null || candidates.isEmpty()) {
            throw new IllegalArgumentException("candidates must not be empty");
        }
        if (affinityKey == null || affinityKey.isBlank()) {
            return fallback.pick(candidates, null);
        }

        InstanceView winner = null;
        double lowest = Double.MAX_VALUE;
        for (InstanceView candidate : candidates) {
            int weight = Math.max(candidate.weight(), 1);
            double u = uniform(hash.apply(affinityKey + "|" + candidate.name()));
            double score = -Math.log(u) / weight;
            if (score < lowest) {
                lowest = score;
                winner = candidate;
            }
        }
        return winner == null ? candidates.get(0) : winner;
    }

    private static double uniform(int hash) {
        return (((long) hash & 0xFFFF_FFFFL) + 1.0) / (HASH_SPACE + 1.0);
    }
}
