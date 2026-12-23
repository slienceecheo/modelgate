package com.modelgate.control;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Holds the snapshot every request path reads. {@link #replace} is the only mutation, and the snapshot it
 * swaps in is immutable, so readers never lock and never see a half-applied configuration.
 *
 * <p>Listeners run after the swap, in registration order. They are how per-instance state that is keyed by
 * instance name (breakers, health records) learns that the set of instances changed: without it a removed
 * instance would keep its state forever and a new one would never be observed.
 */
public class SnapshotHolder {

    private final AtomicReference<ConfigSnapshot> current;
    private final List<java.util.function.Consumer<ConfigSnapshot>> listeners = new CopyOnWriteArrayList<>();

    public SnapshotHolder(ConfigSnapshot initial) {
        this.current = new AtomicReference<>(Objects.requireNonNull(initial, "initial snapshot"));
    }

    public ConfigSnapshot current() {
        return current.get();
    }

    /** The tunables of the snapshot in force; re-read on each call so a new breaker sees current settings. */
    public ConfigSnapshot.Tunables currentTunables() {
        return current.get().tunables();
    }

    public void replace(ConfigSnapshot snapshot) {
        current.set(Objects.requireNonNull(snapshot, "snapshot"));
        for (java.util.function.Consumer<ConfigSnapshot> listener : listeners) {
            listener.accept(snapshot);
        }
    }

    public void addListener(java.util.function.Consumer<ConfigSnapshot> listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
    }
}
