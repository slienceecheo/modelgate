package com.modelgate.control;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;
import java.util.Map;

/**
 * The {@code gateway.bootstrap} block: the topology a fresh installation starts from. Persisted,
 * versioned configuration takes over once the control plane lands; until then this is the only source.
 */
@ConfigurationProperties("gateway.bootstrap")
public record BootstrapProperties(
        List<ServiceProps> services,
        List<InstanceProps> instances,
        List<RouteProps> routes,
        TunablesProps tunables) {

    public record ServiceProps(String name, String adapterType, String loadBalancer, Boolean enabled) {

        /** Convenience for callers that do not set a balancing policy. */
        public ServiceProps(String name, String adapterType, Boolean enabled) {
            this(name, adapterType, null, enabled);
        }
    }

    public record InstanceProps(
            String name,
            String service,
            String baseUrl,
            String modelName,
            Integer weight,
            Boolean enabled,
            String healthPath,
            Map<String, String> headers) {
    }

    public record RouteProps(String modelAlias, String service, Integer priority, Boolean enabled) {
    }

    public record TunablesProps(
            Long firstTokenTimeoutMs,
            Long idleTimeoutMs,
            Long circuitWindowMs,
            Integer circuitMinRequests,
            Double circuitFailureRate,
            Long circuitOpenMs,
            Long circuitProbeTimeoutMs,
            Long healthIntervalMs,
            Integer healthFailureThreshold,
            Integer retryMaxAttempts) {
    }
}
