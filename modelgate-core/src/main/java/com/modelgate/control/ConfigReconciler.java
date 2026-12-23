package com.modelgate.control;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The safety net under the broadcast: every few seconds, compare what the database holds with what this
 * replica has applied, and reload if the database is ahead.
 *
 * <p>Without it, a lost broadcast (Redis down when the change was written, a replica that started between two
 * messages) would leave a replica serving stale configuration indefinitely. With it, the worst case is one
 * interval of staleness.
 */
@Component
public class ConfigReconciler implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(ConfigReconciler.class);
    private static final long INTERVAL_MILLIS = 5_000L;

    private final ConfigService service;
    private final ConfigSubscriber subscriber;
    private final AtomicReference<Disposable> running = new AtomicReference<>();

    public ConfigReconciler(ConfigService service, ConfigSubscriber subscriber) {
        this.service = service;
        this.subscriber = subscriber;
    }

    /** One pass: if the database is ahead of this replica, apply the newest version. */
    public void reconcileOnce() {
        int latest = service.currentVersion();
        if (latest > subscriber.appliedVersion()) {
            LOG.info("config reconciler: database at {}, replica at {} — reloading",
                    latest, subscriber.appliedVersion());
            subscriber.onMessage(String.valueOf(latest));
        }
    }

    @Override
    public void start() {
        if (running.get() != null) {
            return;
        }
        Disposable subscription = Flux.interval(Duration.ofMillis(INTERVAL_MILLIS))
                .flatMap(tick -> Flux.defer(() -> {
                    try {
                        reconcileOnce();
                    } catch (RuntimeException e) {
                        LOG.warn("config reconcile failed: {}", e.toString());
                    }
                    return Flux.empty();
                }))
                .subscribe();
        running.set(subscription);
    }

    @Override
    public void stop() {
        Disposable current = running.getAndSet(null);
        if (current != null) {
            current.dispose();
        }
    }

    @Override
    public boolean isRunning() {
        Disposable current = running.get();
        return current != null && !current.isDisposed();
    }
}
