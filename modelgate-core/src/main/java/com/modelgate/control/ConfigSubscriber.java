package com.modelgate.control;

import com.modelgate.ratelimit.RateLimiterProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

/**
 * Applies config versions this replica learns about: from the Redis channel, and once at startup.
 *
 * <p>The applied version is the single source of truth for "what is this replica running". A notification
 * only triggers a reload when it names a <em>newer</em> version — an older or duplicate message must not pull
 * the replica backwards. Startup sets the applied version to whatever the database currently holds, so the
 * first broadcast and the first reconcile both see "already applied" rather than "behind".
 *
 * <p>The reconciler compares the database's newest version with this number on an interval. Between the two
 * the replica converges even when no broadcast arrives (Redis disabled, message lost, process restarted mid
 * publish).
 */
@Component
public class ConfigSubscriber implements SmartLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(ConfigSubscriber.class);

    private final ConfigService service;
    private final SnapshotHolder holder;
    private final ReactiveStringRedisTemplate template;
    private final RateLimiterProperties properties;

    private volatile int appliedVersion = 0;
    private volatile Disposable subscription;

    @org.springframework.beans.factory.annotation.Autowired
    public ConfigSubscriber(ConfigService service, SnapshotHolder holder,
            ObjectProvider<ReactiveStringRedisTemplate> template,
            RateLimiterProperties properties) {
        this(service, holder, template.getIfAvailable(), properties);
    }

    ConfigSubscriber(ConfigService service, SnapshotHolder holder,
            ReactiveStringRedisTemplate template, RateLimiterProperties properties) {
        this.service = service;
        this.holder = holder;
        this.template = template;
        this.properties = properties == null ? RateLimiterProperties.disabled() : properties;
    }

    public int appliedVersion() {
        return appliedVersion;
    }

    /** Apply a notification payload (the version number as text). Ignored unless it is newer. */
    public synchronized void onMessage(String payload) {
        if (payload == null || payload.isBlank()) {
            return;
        }
        int version;
        try {
            version = Integer.parseInt(payload.trim());
        } catch (NumberFormatException e) {
            LOG.warn("ignoring unparseable config notification: {}", payload);
            return;
        }
        if (version <= appliedVersion) {
            return;
        }
        try {
            ConfigSnapshot snapshot = service.loadLatest(holder);
            // Record what was actually loaded, not what the message claimed. A broadcast can name a version
            // newer than the row it refers to (another replica's write, a manual publisher): believing the
            // message would mark this replica as running a version it never read, and the reconciler would
            // then skip the rows in between.
            appliedVersion = service.currentVersion();
            LOG.info("applied config version {}: {}", appliedVersion, snapshot.services().size() + " services");
        } catch (RuntimeException e) {
            LOG.warn("could not apply config version {}: {}", version, e.toString());
        }
    }

    @Override
    public void start() {
        try {
            service.loadLatest(holder);
            appliedVersion = service.currentVersion();
        } catch (RuntimeException e) {
            LOG.warn("could not load the latest config version at startup: {}", e.toString());
        }

        if (template == null) {
            LOG.warn("no Redis client available; config updates will only arrive via the reconciler");
            return;
        }
        try {
            subscription = template.listenTo(org.springframework.data.redis.listener.ChannelTopic
                            .of(ConfigBroadcaster.CHANNEL))
                    .flatMap(message -> Mono.fromRunnable(() -> onMessage(message.getMessage())))
                    .doOnError(error -> LOG.warn("config subscription failed: {}", error.toString()))
                    .subscribe();
        } catch (RuntimeException e) {
            LOG.warn("could not subscribe to config updates: {}", e.toString());
        }
    }

    @Override
    public void stop() {
        Disposable current = subscription;
        subscription = null;
        if (current != null) {
            current.dispose();
        }
    }

    @Override
    public boolean isRunning() {
        return subscription != null && !subscription.isDisposed();
    }
}
