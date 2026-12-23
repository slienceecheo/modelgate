package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Which instances are currently believed reachable. Two sources feed it: passive observations (a request
 * succeeding or failing) and active probes. A probe verdict is authoritative — it sets the state outright —
 * while passive failures have to accumulate to {@code healthFailureThreshold} before the instance is marked
 * down, so one unlucky request does not remove a healthy endpoint.
 */
@Component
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
        private final AtomicInteger consecutiveFailures = new AtomicInteger();
    }
}
