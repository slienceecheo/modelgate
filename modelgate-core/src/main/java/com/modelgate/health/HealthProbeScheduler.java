package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Probing loop over the configured instances.
 *
 * <p>Once per {@code healthIntervalMs} every enabled instance that has a health path is probed and its verdict
 * written to the registry, at most eight at a time so one slow upstream does not stall the round.
 *
 * <p>An instance with no {@code healthPath} is skipped outright — it produces no verdict at all. Falling back
 * to "probe returned true" would be worse than useless: every cycle would resurrect an instance that passive
 * observations had just marked down, and the down state would last at most one interval.
 *
 * <p>A {@link SmartLifecycle} rather than a scheduler annotation so {@link #probeOnce()} can be driven
 * synchronously from a test without waiting for a tick.
 */
@Component
public class HealthProbeScheduler implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(HealthProbeScheduler.class);
    private static final int MAX_CONCURRENCY = 8;

    private final SnapshotHolder holder;
    private final HealthRegistry registry;
    private final HealthProbe probe;
    private final ConfigSnapshot.Tunables tunables;
    private final AtomicReference<reactor.core.Disposable> running = new AtomicReference<>();

    public HealthProbeScheduler(SnapshotHolder holder, HealthRegistry registry, HealthProbe probe,
            ConfigSnapshot.Tunables tunables) {
        this.holder = holder;
        this.registry = registry;
        this.probe = probe;
        this.tunables = tunables;
    }

    public Mono<Void> probeOnce() {
        return Flux.fromIterable(holder.current().instances())
                .filter(ConfigSnapshot.InstanceDef::enabled)
                .filter(instance -> instance.healthPath() != null && !instance.healthPath().isBlank())
                .flatMap(instance -> probe.probe(instance)
                        .defaultIfEmpty(false)
                        .onErrorReturn(false)
                        .doOnNext(healthy -> registry.markProbe(instance.name(), healthy)),
                        MAX_CONCURRENCY)
                .then();
    }

    @Override
    public void start() {
        if (running.get() != null) {
            return;
        }
        reactor.core.Disposable subscription = Flux.interval(Duration.ofMillis(tunables.healthIntervalMs()))
                .flatMap(tick -> probeOnce())
                .onErrorContinue((error, value) -> LOG.warn("health probe round failed: {}", error.toString()))
                .subscribe();
        running.set(subscription);
    }

    @Override
    public void stop() {
        reactor.core.Disposable subscription = running.getAndSet(null);
        if (subscription != null) {
            subscription.dispose();
        }
    }

    @Override
    public boolean isRunning() {
        reactor.core.Disposable subscription = running.get();
        return subscription != null && !subscription.isDisposed();
    }
}
