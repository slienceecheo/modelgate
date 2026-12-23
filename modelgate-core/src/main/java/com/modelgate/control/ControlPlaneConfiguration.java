package com.modelgate.control;

import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.health.HealthProbeScheduler;
import com.modelgate.health.HealthRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ControlPlaneConfiguration {

    @Bean
    public SnapshotHolder snapshotHolder(BootstrapConfigLoader loader) {
        return new SnapshotHolder(loader.load());
    }

    /** The live tunables are those of the snapshot in force; injected as a bean so collaborators stop
     * reaching into the holder for them. */
    @Bean
    public ConfigSnapshot.Tunables tunables(SnapshotHolder holder) {
        return holder.current().tunables();
    }

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry(SnapshotHolder holder) {
        CircuitBreakerRegistry registry = new CircuitBreakerRegistry(holder.current().tunables());
        registry.reconcile(instanceNames(holder));
        return registry;
    }

    @Bean
    public HealthRegistry healthRegistry(SnapshotHolder holder) {
        HealthRegistry registry = new HealthRegistry(holder.current().tunables());
        registry.reconcile(instanceNames(holder));
        return registry;
    }

    @Bean
    public HealthProbeScheduler healthProbeScheduler(SnapshotHolder holder, HealthRegistry health,
            com.modelgate.health.HealthProbe probe, ConfigSnapshot.Tunables tunables) {
        return new HealthProbeScheduler(holder, health, probe, tunables);
    }

    private static java.util.List<String> instanceNames(SnapshotHolder holder) {
        return holder.current().instances().stream().map(ConfigSnapshot.InstanceDef::name).toList();
    }
}
