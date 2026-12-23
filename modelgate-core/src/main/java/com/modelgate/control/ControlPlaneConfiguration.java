package com.modelgate.control;

import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.health.HealthProbe;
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

    @Bean
    public ConfigSnapshot.Tunables tunables(SnapshotHolder holder, BootstrapConfigLoader loader) {
        return holder.current().tunables();
    }

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry(SnapshotHolder holder) {
        CircuitBreakerRegistry registry = new CircuitBreakerRegistry(holder::currentTunables);
        registry.reconcile(instanceNames(holder));
        holder.addListener(snapshot -> registry.reconcile(instanceNames(snapshot)));
        return registry;
    }

    @Bean
    public HealthRegistry healthRegistry(SnapshotHolder holder) {
        HealthRegistry registry = new HealthRegistry(holder.current().tunables());
        registry.reconcile(instanceNames(holder));
        holder.addListener(snapshot -> registry.reconcile(instanceNames(snapshot)));
        return registry;
    }

    @Bean
    public HealthProbeScheduler healthProbeScheduler(SnapshotHolder holder, HealthRegistry health,
            HealthProbe probe, ConfigSnapshot.Tunables tunables) {
        return new HealthProbeScheduler(holder, health, probe, tunables);
    }

    private static java.util.List<String> instanceNames(SnapshotHolder holder) {
        return instanceNames(holder.current());
    }

    private static java.util.List<String> instanceNames(ConfigSnapshot snapshot) {
        return snapshot.instances().stream().map(ConfigSnapshot.InstanceDef::name).toList();
    }
}
