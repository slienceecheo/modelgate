package com.modelgate.route;

import com.modelgate.balance.LoadBalancer;
import com.modelgate.balance.SmoothWeightedRoundRobin;
import com.modelgate.circuit.CircuitBreaker;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.circuit.CircuitState;
import com.modelgate.health.HealthRegistry;
import com.modelgate.spi.InstanceView;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Turns a routing plan into one endpoint that is actually allowed to take a request.
 *
 * <p>Two steps, in this order. First filter: an instance whose health says DOWN, or whose breaker is OPEN, is
 * not a candidate. Then pick among the survivors with the configured balancing policy — and ask the chosen
 * breaker for a permit via {@link CircuitBreaker#tryAcquire()}. That last call is not a formality: it is the
 * only call that migrates an OPEN breaker whose timeout has elapsed into HALF_OPEN, and the only call that
 * hands out the single probe permit. A data plane that only read {@code snapshot()} would leave an OPEN
 * instance open forever.
 *
 * <p>{@code tryAcquire()} is called on the winner rather than on every candidate on purpose: a half-open
 * candidate that is never actually used must not hold the one probe permit. If the winner refuses the permit
 * (another request already took the probe), it is dropped from the list and the policy picks again.
 */
@Component
public class CandidateSelector {

    private static final String DEFAULT_BALANCER = "swrr";

    private final CircuitBreakerRegistry circuits;
    private final HealthRegistry health;
    private final Map<String, LoadBalancer> balancers;

    public CandidateSelector(CircuitBreakerRegistry circuits, HealthRegistry health,
            List<LoadBalancer> loadBalancers) {
        this.circuits = circuits;
        this.health = health;
        Map<String, LoadBalancer> byName = new LinkedHashMap<>();
        for (LoadBalancer balancer : loadBalancers) {
            byName.put(balancer.name(), balancer);
        }
        byName.putIfAbsent(DEFAULT_BALANCER, new SmoothWeightedRoundRobin());
        this.balancers = Map.copyOf(byName);
    }

    public Selection select(RoutingPlan plan, String affinityKey) {
        return trySelect(plan, affinityKey)
                .orElseThrow(() -> new NoAvailableInstanceException(plan.adapterType()));
    }

    public Optional<Selection> trySelect(RoutingPlan plan, String affinityKey) {
        // Filter on health only. Whether a breaker is OPEN is answered by tryAcquire() below, because that is
        // the call which also migrates an OPEN breaker whose timeout has elapsed into HALF_OPEN. Filtering on
        // snapshot().state() here would exclude an expired breaker forever: the read never migrates.
        List<InstanceView> eligible = new ArrayList<>();
        for (InstanceView candidate : plan.candidates()) {
            if (health.isUp(candidate.name())) {
                eligible.add(candidate);
            }
        }

        LoadBalancer balancer = balancers.getOrDefault(plan.loadBalancer(), balancers.get(DEFAULT_BALANCER));

        List<InstanceView> remaining = new ArrayList<>(eligible);
        for (int attempt = 0; attempt < plan.candidates().size() && !remaining.isEmpty(); attempt++) {
            InstanceView picked = balancer.pick(remaining, affinityKey);
            CircuitBreaker breaker = circuits.forInstance(picked.name());
            if (breaker.tryAcquire()) {
                return Optional.of(new Selection(picked, plan.adapterType(), breaker, breaker.isHalfOpen()));
            }
            remaining.removeIf(candidate -> candidate.name().equals(picked.name()));
        }
        return Optional.empty();
    }
}
