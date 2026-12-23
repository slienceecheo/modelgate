package com.modelgate.control;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Holds the snapshot every request path reads. {@link #replace} is the only mutation, and the snapshot it
 * swaps in is immutable, so readers never lock and never see a half-applied configuration.
 */
public class SnapshotHolder {

    private final AtomicReference<ConfigSnapshot> current;

    public SnapshotHolder(ConfigSnapshot initial) {
        this.current = new AtomicReference<>(Objects.requireNonNull(initial, "initial snapshot"));
    }

    public ConfigSnapshot current() {
        return current.get();
    }

    public void replace(ConfigSnapshot snapshot) {
        current.set(Objects.requireNonNull(snapshot, "snapshot"));
    }
}
