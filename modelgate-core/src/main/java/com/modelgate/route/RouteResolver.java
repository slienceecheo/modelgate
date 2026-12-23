package com.modelgate.route;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import com.modelgate.spi.InstanceView;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Resolves a public model alias into the protocol to use and the endpoints that can serve it. Highest
 * priority wins; ties are broken by declaration order so routing stays deterministic.
 */
@Component
public class RouteResolver {

    private final SnapshotHolder holder;

    public RouteResolver(SnapshotHolder holder) {
        this.holder = holder;
    }

    public RoutingPlan resolve(String modelAlias) {
        ConfigSnapshot snapshot = holder.current();

        ConfigSnapshot.RouteDef route = snapshot.routes().stream()
                .filter(r -> r.enabled() && Objects.equals(r.modelAlias(), modelAlias))
                .max((a, b) -> Integer.compare(a.priority(), b.priority()))
                .orElseThrow(() -> new ModelNotFoundException(modelAlias));

        ConfigSnapshot.ServiceDef service = snapshot.services().stream()
                .filter(s -> s.enabled() && Objects.equals(s.name(), route.service()))
                .findFirst()
                .orElseThrow(() -> new ModelNotFoundException(modelAlias));

        List<InstanceView> candidates = snapshot.instances().stream()
                .filter(i -> i.enabled() && Objects.equals(i.service(), service.name()))
                .map(RouteResolver::toView)
                .toList();

        if (candidates.isEmpty()) {
            throw new NoAvailableInstanceException(modelAlias);
        }

        return new RoutingPlan(service.adapterType(), candidates, service.loadBalancer());
    }

    /** Model aliases the gateway publicly advertises, one per enabled route, ordered by priority. */
    public List<String> listedModels() {
        return holder.current().routes().stream()
                .filter(ConfigSnapshot.RouteDef::enabled)
                .sorted((a, b) -> Integer.compare(b.priority(), a.priority()))
                .map(ConfigSnapshot.RouteDef::modelAlias)
                .distinct()
                .toList();
    }

    /** The rate limit rules that could apply to this instance or this caller. */
    public java.util.List<com.modelgate.ratelimit.RateLimitRule> rulesFor(String instanceName,
            String apiKeyId) {
        return holder.current().rateLimits().stream()
                .filter(rule -> rule.matchesInstance(instanceName) || rule.matchesApiKey(apiKeyId))
                .toList();
    }

    private static InstanceView toView(ConfigSnapshot.InstanceDef def) {
        return new InstanceView(
                def.name(),
                def.service(),
                def.baseUrl(),
                def.modelName(),
                def.weight(),
                def.enabled(),
                Optional.ofNullable(def.headers()).orElse(java.util.Map.of()));
    }
}
