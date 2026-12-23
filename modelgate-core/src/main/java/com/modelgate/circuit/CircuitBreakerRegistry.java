package com.modelgate.circuit;

import com.modelgate.control.ConfigSnapshot;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * One breaker per instance name, living for the lifetime of the process.
 *
 * <p>{@link #reconcile} follows the configured instance list: vanished instances lose their breaker, new ones
 * get one built from the current tunables, and instances that are still configured keep the breaker they
 * already had. Rebuilding an existing breaker would zero its failure window — a configuration refresh would
 * silently forget that an upstream had been failing.
 */
public class CircuitBreakerRegistry {

    private final java.util.function.Supplier<ConfigSnapshot.Tunables> tunables;
    private final Map<String, CircuitBreaker> breakers = new ConcurrentHashMap<>();

    public CircuitBreakerRegistry(ConfigSnapshot.Tunables tunables) {
        this(() -> tunables);
    }

    /**
     * @param tunables read on each breaker creation, so a breaker added after a configuration change is built
     *                 from the tunables in force at that moment rather than the ones the process started with
     */
    public CircuitBreakerRegistry(java.util.function.Supplier<ConfigSnapshot.Tunables> tunables) {
        this.tunables = tunables;
    }

    public CircuitBreaker forInstance(String instanceName) {
        return breakers.computeIfAbsent(instanceName, this::newBreaker);
    }

    public Map<String, CircuitSnapshot> snapshots() {
        Map<String, CircuitSnapshot> view = new java.util.LinkedHashMap<>();
        breakers.forEach((name, breaker) -> view.put(name, breaker.snapshot()));
        return Map.copyOf(view);
    }

    /** Drop breakers for instances that no longer exist, and add one for any new instance. */
    public void reconcile(Collection<String> liveInstanceNames) {
        breakers.keySet().removeIf(name -> !liveInstanceNames.contains(name));
        liveInstanceNames.forEach(this::forInstance);
    }

    /** Forget an instance's history and start fresh. Intended for an operator-facing reset. */
    public void reset(String instanceName) {
        breakers.remove(instanceName);
    }

    private CircuitBreaker newBreaker(String name) {
        ConfigSnapshot.Tunables current = tunables.get();
        return new StaticCircuitBreaker(
                name,
                current.circuitWindowMs(),
                10,
                current.circuitMinRequests(),
                current.circuitFailureRate(),
                current.circuitOpenMs(),
                current.circuitProbeTimeoutMs(),
                System::currentTimeMillis);
    }
}
