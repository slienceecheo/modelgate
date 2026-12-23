package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Which instances are currently believed reachable.
 *
 * <p>Health is the active probe's answer. A failed request feeds the circuit breaker and does not mark the
 * instance down — a passive counter would remove the endpoint from the candidate list after a few failures,
 * before the breaker could reach its own minimum volume, so the breaker would never trip. The passive
 * threshold ({@code healthFailureThreshold}) and {@link #recordFailure} remain in the public API because the
 * configuration schema carries the field; nothing in the request path calls them.
 */
public class HealthRegistry {

    private final int failureThreshold;
    private final Map<String, Entry> entries = new ConcurrentHashMap<>();

    public HealthRegistry(ConfigSnapshot.Tunables tunables) {
        this.failureThreshold = tunables.healthFailureThreshold();
    }

    public InstanceHealth of(String instanceName) {
        Entry entry = entries.get(instanceName);
        return entry == null ? InstanceHealth.UNKNOWN : entry.state;
    }

    /** UNKNOWN counts as up: an instance nobody has observed yet has not been proven bad. */
    public boolean isUp(String instanceName) {
        return of(instanceName) != InstanceHealth.DOWN;
    }

    /**
     * Passive failure signal. Not called by the request path (see the class Javadoc); kept for the configured
     * passive threshold and for callers that want to feed an external reachability check in.
     */
    public void recordFailure(String instanceName) {
        Entry entry = entries.computeIfAbsent(instanceName, name -> new Entry());
        int consecutive = entry.consecutiveFailures.incrementAndGet();
        if (consecutive >= failureThreshold) {
            entry.state = InstanceHealth.DOWN;
        }
    }

    public void recordSuccess(String instanceName) {
        Entry entry = entries.computeIfAbsent(instanceName, name -> new Entry());
        entry.consecutiveFailures.set(0);
        entry.state = InstanceHealth.UP;
    }

    /** A probe verdict is authoritative: it sets the state outright, whichever way it went. */
    public void markProbe(String instanceName, boolean healthy) {
        Entry entry = entries.computeIfAbsent(instanceName, name -> new Entry());
        entry.consecutiveFailures.set(0);
        entry.state = healthy ? InstanceHealth.UP : InstanceHealth.DOWN;
    }

    public Map<String, InstanceHealth> snapshot() {
        Map<String, InstanceHealth> view = new LinkedHashMap<>();
        entries.forEach((name, entry) -> view.put(name, entry.state));
        return Map.copyOf(view);
    }

    /** Drop vanished instances, add new ones as UNKNOWN. Existing states are untouched. */
    public void reconcile(Collection<String> liveInstanceNames) {
        entries.keySet().removeIf(name -> !liveInstanceNames.contains(name));
        liveInstanceNames.forEach(name -> entries.computeIfAbsent(name, n -> new Entry()));
    }

    private static final class Entry {
        private volatile InstanceHealth state = InstanceHealth.UNKNOWN;
        private final java.util.concurrent.atomic.AtomicInteger consecutiveFailures =
                new java.util.concurrent.atomic.AtomicInteger();
    }
}
