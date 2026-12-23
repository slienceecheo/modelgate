package com.modelgate.control;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * Turns the optional bootstrap properties into a snapshot, filling in the defaults a hand-written YAML
 * file naturally leaves out.
 */
@Component
public class BootstrapConfigLoader {

    private final BootstrapProperties properties;

    public BootstrapConfigLoader(BootstrapProperties properties) {
        this.properties = properties;
    }

    public ConfigSnapshot load() {
        return new ConfigSnapshot(
                services(),
                instances(),
                routes(),
                tunables(),
                rateLimits());
    }

    private List<ConfigSnapshot.ServiceDef> services() {
        List<BootstrapProperties.ServiceProps> source = properties.services();
        if (source == null) {
            return List.of();
        }
        return source.stream()
                .map(s -> new ConfigSnapshot.ServiceDef(
                        s.name(), s.adapterType(), s.loadBalancer(), enabled(s.enabled())))
                .toList();
    }

    private List<ConfigSnapshot.InstanceDef> instances() {
        List<BootstrapProperties.InstanceProps> source = properties.instances();
        if (source == null) {
            return List.of();
        }
        return source.stream()
                .map(i -> new ConfigSnapshot.InstanceDef(
                        i.name(),
                        i.service(),
                        i.baseUrl(),
                        i.modelName(),
                        i.weight() == null ? 1 : i.weight(),
                        enabled(i.enabled()),
                        i.healthPath(),
                        i.headers() == null ? Map.of() : i.headers()))
                .toList();
    }

    private List<ConfigSnapshot.RouteDef> routes() {
        List<BootstrapProperties.RouteProps> source = properties.routes();
        if (source == null) {
            return List.of();
        }
        return source.stream()
                .map(r -> new ConfigSnapshot.RouteDef(
                        r.modelAlias(),
                        r.service(),
                        r.priority() == null ? 0 : r.priority(),
                        enabled(r.enabled())))
                .toList();
    }

    private ConfigSnapshot.Tunables tunables() {
        BootstrapProperties.TunablesProps source = properties.tunables();
        if (source == null) {
            return ConfigSnapshot.Tunables.defaults();
        }
        ConfigSnapshot.Tunables def = ConfigSnapshot.Tunables.defaults();
        return new ConfigSnapshot.Tunables(
                source.firstTokenTimeoutMs() == null ? def.firstTokenTimeoutMs() : source.firstTokenTimeoutMs(),
                source.idleTimeoutMs() == null ? def.idleTimeoutMs() : source.idleTimeoutMs(),
                source.circuitWindowMs() == null ? def.circuitWindowMs() : source.circuitWindowMs(),
                source.circuitMinRequests() == null ? def.circuitMinRequests() : source.circuitMinRequests(),
                source.circuitFailureRate() == null ? def.circuitFailureRate() : source.circuitFailureRate(),
                source.circuitOpenMs() == null ? def.circuitOpenMs() : source.circuitOpenMs(),
                source.circuitProbeTimeoutMs() == null ? def.circuitProbeTimeoutMs() : source.circuitProbeTimeoutMs(),
                source.healthIntervalMs() == null ? def.healthIntervalMs() : source.healthIntervalMs(),
                source.healthFailureThreshold() == null ? def.healthFailureThreshold() : source.healthFailureThreshold(),
                source.retryMaxAttempts() == null ? def.retryMaxAttempts() : source.retryMaxAttempts());
    }

    private List<com.modelgate.ratelimit.RateLimitRule> rateLimits() {
        List<BootstrapProperties.RateLimitProps> source = properties.rateLimits();
        if (source == null) {
            return List.of();
        }
        return source.stream()
                .filter(r -> r.limit() != null && r.limit() > 0)
                .map(r -> new com.modelgate.ratelimit.RateLimitRule(
                        r.scope(),
                        r.target(),
                        r.algorithm(),
                        r.limit(),
                        r.windowMs() == null ? 1_000 : r.windowMs(),
                        r.warmupMs() == null ? 0 : r.warmupMs()))
                .toList();
    }

    private static boolean enabled(Boolean value) {
        return value == null || value;
    }
}
