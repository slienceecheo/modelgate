package com.modelgate.control;

import com.modelgate.ratelimit.RateLimitRule;

import java.util.List;
import java.util.Map;

/**
 * Immutable view of the whole gateway topology. The data plane reads it lock-free; a configuration change
 * swaps the reference rather than mutating anything in place.
 */
public record ConfigSnapshot(
        List<ServiceDef> services,
        List<InstanceDef> instances,
        List<RouteDef> routes,
        Tunables tunables,
        List<RateLimitRule> rateLimits) {

    public ConfigSnapshot {
        services = services == null ? List.of() : List.copyOf(services);
        instances = instances == null ? List.of() : List.copyOf(instances);
        routes = routes == null ? List.of() : List.copyOf(routes);
        tunables = tunables == null ? Tunables.defaults() : tunables;
        rateLimits = rateLimits == null ? List.of() : List.copyOf(rateLimits);
    }

    /** Convenience for callers with no rate limit rules. */
    public ConfigSnapshot(List<ServiceDef> services, List<InstanceDef> instances, List<RouteDef> routes,
            Tunables tunables) {
        this(services, instances, routes, tunables, List.of());
    }

    /** One upstream service: a (protocol, adapter) pair the gateway can talk to. */
    public record ServiceDef(String name, String adapterType, String loadBalancer, boolean enabled) {

        public ServiceDef {
            loadBalancer = loadBalancer == null || loadBalancer.isBlank() ? "swrr" : loadBalancer;
        }

        /** Convenience for callers that do not care about the balancing policy. */
        public ServiceDef(String name, String adapterType, boolean enabled) {
            this(name, adapterType, "swrr", enabled);
        }
    }

    /** One real endpoint behind a service. */
    public record InstanceDef(
            String name,
            String service,
            String baseUrl,
            String modelName,
            int weight,
            boolean enabled,
            String healthPath,
            Map<String, String> headers) {

        public InstanceDef {
            headers = headers == null ? Map.of() : Map.copyOf(headers);
        }
    }

    /** One publicly addressable model alias, routed to a service. */
    public record RouteDef(String modelAlias, String service, int priority, boolean enabled) {
    }

    /** Knobs that apply to every request path. */
    public record Tunables(
            long firstTokenTimeoutMs,
            long idleTimeoutMs,
            long circuitWindowMs,
            int circuitMinRequests,
            double circuitFailureRate,
            long circuitOpenMs,
            long circuitProbeTimeoutMs,
            long healthIntervalMs,
            int healthFailureThreshold,
            int retryMaxAttempts) {

        public static Tunables defaults() {
            return new Tunables(30_000, 60_000, 10_000, 20, 0.5, 30_000, 2_000, 5_000, 3, 2);
        }
    }
}
