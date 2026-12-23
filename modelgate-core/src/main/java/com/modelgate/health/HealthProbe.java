package com.modelgate.health;

import com.modelgate.control.ConfigSnapshot;
import reactor.core.publisher.Mono;

/** One active health check against an instance. Returns true when the instance looks reachable. */
@FunctionalInterface
public interface HealthProbe {

    Mono<Boolean> probe(ConfigSnapshot.InstanceDef instance);
}
