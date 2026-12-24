package com.modelgate.access;

import com.modelgate.control.admin.ApiKeyRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * Which raw API keys are currently allowed on the data plane.
 *
 * <p>The check is by <em>identity</em> (the truncated SHA-256 the limiter also uses), never by the raw secret:
 * the database never sees the secret, and comparing a secret against stored state is exactly what a leaked
 * table would let an attacker do. A caller sends {@code X-Api-Key}; the hash is computed and looked up in a
 * set of enabled identities held in memory.
 *
 * <p>The set is a snapshot refreshed on every write through the admin API and at startup. It is deliberately
 * not read from the database per request: an auth gate that queries a database on every request turns the
 * gateway into that database's bottleneck, and a stale-by-one-write window is the same trade the control
 * plane already makes for the topology.
 *
 * <p>This is off by default ({@code gateway.auth.enabled=false}): the README has always stated that the data
 * plane does not authenticate callers, and turning it on is a deliberate deployment choice, not an upgrade
 * that happens to existing tests.
 */
@Component
public class ApiKeyGate {

    private static final Logger LOG = LoggerFactory.getLogger(ApiKeyGate.class);

    private final ApiKeyRepository repository;
    private final boolean enabled;

    /** Enabled key identities, refreshed on every admin write. Immutable, swapped by reference. */
    private volatile Set<String> enabledIdentities = Set.of();
    private volatile boolean loaded;

    public ApiKeyGate(ApiKeyRepository repository,
            @org.springframework.beans.factory.annotation.Value("${gateway.auth.enabled:false}")
            boolean enabled) {
        this.repository = repository;
        this.enabled = enabled;
    }

    @jakarta.annotation.PostConstruct
    void loadAtStartup() {
        if (enabled) {
            refresh();
        }
    }

    public boolean enabled() {
        return enabled;
    }

    /**
     * True when this identity may call the data plane. When the gate is off every identity is allowed (that
     * has always been the case and is what the README documents); when it is on an unknown or blank identity
     * is refused.
     */
    public boolean allows(String identity) {
        if (!enabled) {
            return true;
        }
        if (!loaded) {
            return false;   // no keys loaded yet: fail closed rather than let everyone through
        }
        return identity != null && enabledIdentities.contains(identity);
    }

    /** Re-read the enabled identities from the database. Called at startup and after every admin write. */
    public synchronized void refresh() {
        try {
            Set<String> next = new java.util.HashSet<>();
            for (ApiKeyRepository.ApiKeyRow row : repository.list()) {
                if (row.enabled()) {
                    next.add(row.keyHash());
                }
            }
            this.enabledIdentities = Set.copyOf(next);
            this.loaded = true;
        } catch (RuntimeException e) {
            // A refresh that fails keeps the previous set: the last known-good allow-list beats opening up.
            LOG.warn("could not refresh the api key allow-list: {}", e.toString());
        }
    }

    public int size() {
        return enabledIdentities.size();
    }
}
