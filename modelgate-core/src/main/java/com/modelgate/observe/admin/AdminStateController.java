package com.modelgate.observe.admin;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.circuit.CircuitBreakerRegistry;
import com.modelgate.circuit.CircuitSnapshot;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.ConfigService;
import com.modelgate.control.ConfigSubscriber;
import com.modelgate.control.SnapshotHolder;
import com.modelgate.health.HealthRegistry;
import com.modelgate.health.InstanceHealth;
import com.modelgate.observe.CallRecordRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Read-only state for the console: what is configured, what is healthy, what is breaking, and how the gateway is
 * doing right now.
 *
 * <p>The topology and the two registries are read from memory, so those endpoints answer without touching the
 * database. The headline numbers on {@code /overview} — QPS, error rate, latency percentiles — come from the
 * Micrometer timers rather than from {@code call_record}, and that choice is not cosmetic: a rate-limited or
 * no-instance request is rejected before any upstream call and is therefore never written to the history, so a
 * database aggregate would report a healthier error rate than the gateway actually served.
 */
@RestController
public class AdminStateController {

    private final SnapshotHolder holder;
    private final HealthRegistry health;
    private final CircuitBreakerRegistry circuits;
    private final CallRecordRepository calls;
    private final ConfigSubscriber subscriber;
    private final ConfigService configService;
    private final MeterRegistry meters;
    private final ObjectMapper mapper;

    public AdminStateController(SnapshotHolder holder, HealthRegistry health, CircuitBreakerRegistry circuits,
            CallRecordRepository calls, ConfigSubscriber subscriber,
            ConfigService configService, MeterRegistry meters, ObjectMapper mapper) {
        this.holder = holder;
        this.health = health;
        this.circuits = circuits;
        this.calls = calls;
        this.subscriber = subscriber;
        this.configService = configService;
        this.meters = meters;
        this.mapper = mapper;
    }

    @GetMapping("/admin/api/overview")
    public Mono<Void> overview(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ConfigSnapshot snapshot = holder.current();
            Map<String, CircuitSnapshot> circuitSnapshots = circuits.snapshots();
            Map<String, InstanceHealth> healthSnapshots = health.snapshot();

            long openCircuits = circuitSnapshots.values().stream()
                    .filter(circuit -> circuit.state() == com.modelgate.circuit.CircuitState.OPEN)
                    .count();
            long downInstances = healthSnapshots.values().stream()
                    .filter(state -> state == InstanceHealth.DOWN)
                    .count();

            ObjectNode root = mapper.createObjectNode();
            root.put("services", snapshot.services().size());
            root.put("instances", snapshot.instances().size());
            root.put("routes", snapshot.routes().size());
            root.put("rateLimits", snapshot.rateLimits().size());
            root.put("openCircuits", openCircuits);
            root.put("downInstances", downInstances);
            root.put("calls", calls.count());
            root.put("totalCost", calls.totalCost().toPlainString());
            root.put("appliedVersion", subscriber.appliedVersion());
            root.put("latestVersion", configService.currentVersion());

            RequestStats stats = requestStats();
            root.put("requestCount", stats.count());
            root.put("errorCount", stats.errors());
            root.put("errorRate", stats.count() == 0 ? 0.0 : (double) stats.errors() / stats.count());
            root.put("cancelledCount", stats.cancelled());
            root.put("qps", stats.qps());
            root.put("p50Ms", stats.p50Ms());
            root.put("p95Ms", stats.p95Ms());
            root.put("p99Ms", stats.p99Ms());
            return root;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(root -> write(response, HttpStatus.OK, root));
    }

    @GetMapping("/admin/api/services")
    public Mono<Void> services(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ConfigSnapshot snapshot = holder.current();
            // Read the breaker map once; `forInstance` would create a breaker for a name it has not seen, and a
            // page load must not mutate the registry it is reporting on.
            Map<String, CircuitSnapshot> breakerSnapshots = circuits.snapshots();
            ArrayNode array = mapper.createArrayNode();
            for (ConfigSnapshot.ServiceDef service : snapshot.services()) {
                ObjectNode node = array.addObject();
                node.put("name", service.name());
                node.put("adapterType", service.adapterType());
                node.put("loadBalancer", service.loadBalancer());
                node.put("enabled", service.enabled());

                ArrayNode instances = node.putArray("instances");
                for (ConfigSnapshot.InstanceDef instance : snapshot.instances()) {
                    if (!instance.service().equals(service.name())) {
                        continue;
                    }
                    ObjectNode item = instances.addObject();
                    item.put("name", instance.name());
                    item.put("baseUrl", instance.baseUrl());
                    item.put("modelName", instance.modelName());
                    item.put("weight", instance.weight());
                    item.put("enabled", instance.enabled());
                    item.put("health", health.of(instance.name()).name());
                    CircuitSnapshot breaker = breakerSnapshots.get(instance.name());
                    // UNKNOWN rather than CLOSED when the registry has no breaker for this name: reporting a
                    // state the gateway does not actually have would hide a registry that is out of step with
                    // the configured topology. (Normally reconcile gives every configured instance one.)
                    item.put("circuitState", breaker == null ? "UNKNOWN" : breaker.state().name());
                }
            }
            return array;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(array -> write(response, HttpStatus.OK, array));
    }

    @GetMapping("/admin/api/routes")
    public Mono<Void> routes(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ArrayNode array = mapper.createArrayNode();
            for (ConfigSnapshot.RouteDef route : holder.current().routes()) {
                ObjectNode node = array.addObject();
                node.put("modelAlias", route.modelAlias());
                node.put("service", route.service());
                node.put("priority", route.priority());
                node.put("enabled", route.enabled());
            }
            return array;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(array -> write(response, HttpStatus.OK, array));
    }

    @GetMapping("/admin/api/ratelimits")
    public Mono<Void> rateLimits(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ArrayNode array = mapper.createArrayNode();
            for (com.modelgate.ratelimit.RateLimitRule rule : holder.current().rateLimits()) {
                ObjectNode node = array.addObject();
                node.put("scope", rule.scope());
                node.put("target", rule.target());
                node.put("algorithm", rule.algorithm());
                node.put("limit", rule.limit());
                node.put("windowMs", rule.windowMs());
                node.put("warmupMs", rule.warmupMs());
            }
            return array;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(array -> write(response, HttpStatus.OK, array));
    }

    @GetMapping("/admin/api/circuits")
    public Mono<Void> circuits(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ArrayNode array = mapper.createArrayNode();
            circuits.snapshots().forEach((instance, snapshot) -> {
                ObjectNode node = array.addObject();
                node.put("instance", instance);
                node.put("state", snapshot.state().name());
                node.put("failureRate", snapshot.failureRate());
                node.put("windowRequests", snapshot.windowRequests());
                node.put("windowFailures", snapshot.windowFailures());
                node.put("openedAtMillis", snapshot.openedAtMillis());
                node.put("health", health.of(instance).name());
            });
            return array;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(array -> write(response, HttpStatus.OK, array));
    }

    /**
     * Aggregate the request counters and the single gateway-wide latency roll-up.
     *
     * <p>The counts come from {@code gateway.requests}, which carries one counter per outcome — summing them
     * cannot double count the way summing timers can, and an outcome that never occurred is simply absent.
     * Failures and rejections are errors; a cancellation is the client's doing and is reported separately
     * rather than inflating the error rate.
     *
     * <p>The percentiles come from {@code gateway.request.latency}, which is deliberately untagged: a percentile
     * cannot be summed, and a median over per-tag timers is not the latency of the traffic (one slow failure
     * timer would outvote a thousand fast successes). One untagged timer gives the real distribution.
     */
    RequestStats requestStats() {
        long requests = 0;
        long success = 0;
        long failure = 0;
        long rejected = 0;
        long cancelled = 0;
        for (Counter counter : meters.find("gateway.requests").counters()) {
            long count = (long) counter.count();
            requests += count;
            String outcome = counter.getId().getTag("outcome");
            if ("success".equals(outcome)) {
                success += count;
            } else if ("cancelled".equals(outcome)) {
                cancelled += count;
            } else if ("rejected".equals(outcome)) {
                rejected += count;
            } else {
                failure += count;
            }
        }

        double uptimeSeconds = Math.max(1, ManagementFactory.getRuntimeMXBean().getUptime() / 1000.0);
        double qps = requests / uptimeSeconds;

        Timer latency = meters.find("gateway.request.latency").timer();
        double p50 = percentile(latency, 0.5);
        double p95 = percentile(latency, 0.95);
        double p99 = percentile(latency, 0.99);

        return new RequestStats(requests, failure + rejected, cancelled, qps,
                p50, p95, p99);
    }

    private static double percentile(Timer timer, double percentile) {
        if (timer == null) {
            return 0.0;
        }
        for (var value : timer.takeSnapshot().percentileValues()) {
            if (Math.abs(value.percentile() - percentile) < 1e-9) {
                return value.value(TimeUnit.MILLISECONDS);
            }
        }
        return 0.0;
    }

    private Mono<Void> write(ServerHttpResponse response, HttpStatus status,
            com.fasterxml.jackson.databind.JsonNode body) {
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(bytes)));
    }

    record RequestStats(long count, long errors, long cancelled, double qps,
            double p50Ms, double p95Ms, double p99Ms) {
    }
}
