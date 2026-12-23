package com.modelgate.balance;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** How many requests are in flight per instance right now. */
public class InFlightTracker {

    private final Map<String, AtomicInteger> counters = new ConcurrentHashMap<>();

    public void enter(String instanceName) {
        counters.computeIfAbsent(instanceName, name -> new AtomicInteger()).incrementAndGet();
    }

    public void exit(String instanceName) {
        AtomicInteger counter = counters.get(instanceName);
        if (counter != null) {
            counter.updateAndGet(value -> value > 0 ? value - 1 : 0);
        }
    }

    public int of(String instanceName) {
        AtomicInteger counter = counters.get(instanceName);
        return counter == null ? 0 : counter.get();
    }
}
