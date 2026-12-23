package com.modelgate.balance;

import com.modelgate.spi.InstanceView;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Nginx's smooth weighted round-robin: each pick adds every candidate's weight to its running total, takes
 * the highest, then subtracts the sum from the winner.
 *
 * <p>Unlike a plain weighted round-robin that emits a run of {@code weight} copies per endpoint, this
 * interleaves: with weights (1, 3) the picks are b b a b, not b b b a. Bursts are what make a weighted
 * round-robin look fine on average while a single upstream still gets hammered in pairs.
 *
 * <p>Running totals are kept per instance name, so a candidates list arriving in a different order does not
 * scramble the sequence. That is why the state lives in a map rather than an array aligned to the list.
 */
public class SmoothWeightedRoundRobin implements LoadBalancer {

    private final Map<String, Integer> currentWeights = new HashMap<>();

    @Override
    public String name() {
        return "swrr";
    }

    @Override
    public synchronized InstanceView pick(List<InstanceView> candidates, String affinityKey) {
        if (candidates == null || candidates.isEmpty()) {
            throw new IllegalArgumentException("candidates must not be empty");
        }

        int totalWeight = 0;
        InstanceView winner = null;
        int winnerCurrent = Integer.MIN_VALUE;

        for (InstanceView candidate : candidates) {
            int weight = Math.max(candidate.weight(), 0);
            totalWeight += weight;
            int current = currentWeights.getOrDefault(candidate.name(), 0) + weight;
            currentWeights.put(candidate.name(), current);
            if (current > winnerCurrent) {
                winnerCurrent = current;
                winner = candidate;
            }
        }

        if (winner == null || totalWeight == 0) {
            return candidates.get(0);
        }

        currentWeights.put(winner.name(), winnerCurrent - totalWeight);
        return winner;
    }
}
