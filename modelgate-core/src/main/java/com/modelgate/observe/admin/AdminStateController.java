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
import com.modelgate.observe.PricingService;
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
    private final PricingService pricing;
    private final ConfigSubscriber subscriber;
    private final ConfigService configService;
    private final MeterRegistry meters;
    private final ObjectMapper mapper;

    public AdminStateController(SnapshotHolder holder, HealthRegistry health, CircuitBreakerRegistry circuits,
            CallRecordRepository calls, PricingService pricing, ConfigSubscriber subscriber,
            ConfigService configService, MeterRegistry meters, ObjectMapper mapper) {
        this.holder = holder;
        this.health = health;
        this.circuits = circuits;
        this.calls = calls;
        this.pricing = pricing;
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
                    item.put("circuitState", circuits.forInstance(instance.name()).snapshot().state().name());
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
     * Aggregate the request timers. Each instance × adapter × stream × outcome combination is its own timer, so
     * the totals are sums over all of them; taking one timer would report a fraction of the traffic.
     */
    private RequestStats requestStats() {
        List<Timer> timers = meters.find("gateway.request.duration").timers().stream().toList();
        long count = 0;
        long errors = 0;
        for (Timer timer : timers) {
            long timerCount = timer.count();
            count += timerCount;
            String outcome = timer.getId().getTag("outcome");
            if (outcome != null && !"success".equals(outcome)) {
                errors += timerCount;
            }
        }

        double uptimeSeconds = Math.max(1, ManagementFactory.getRuntimeMXBean().getUptime() / 1000.0);
        double qps = count / uptimeSeconds;

        // Percentiles are per-timer; report the median of the per-timer p95 across instances rather than inventing
        // a global percentile, which summing cannot produce. The page labels these as per-instance percentiles.
        double p50 = percentileAcross(timers, 0.5);
        double p95 = percentileAcross(timers, 0.95);
        double p99 = percentileAcross(timers, 0.99);

        return new RequestStats(count, errors, qps, p50, p95, p99);
    }

    private static double percentileAcross(List<Timer> timers, double percentile) {
        List<Double> values = timers.stream()
                .map(timer -> timer.takeSnapshot().percentileValues())
                .flatMap(java.util.Arrays::stream)
                .filter(value -> Math.abs(value.percentile() - percentile) < 1e-9)
                .map(value -> value.value(TimeUnit.MILLISECONDS))
                .sorted()
                .toList();
        if (values.isEmpty()) {
            return 0.0;
        }
        return values.get(values.size() / 2);
    }

    private Mono<Void> write(ServerHttpResponse response, HttpStatus status,
            com.fasterxml.jackson.databind.JsonNode body) {
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(bytes)));
    }

    private record RequestStats(long count, long errors, double qps, double p50Ms, double p95Ms, double p99Ms) {
    }
}
