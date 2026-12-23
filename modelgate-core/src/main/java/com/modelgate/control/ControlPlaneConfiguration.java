package com.modelgate.control;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ControlPlaneConfiguration {

    @Bean
    public SnapshotHolder snapshotHolder(BootstrapConfigLoader loader) {
        return new SnapshotHolder(loader.load());
    }
}
