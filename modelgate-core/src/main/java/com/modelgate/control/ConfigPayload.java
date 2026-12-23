package com.modelgate.control;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.ratelimit.RateLimitRule;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The JSON shape of one configuration version.
 *
 * <p>Written by hand over {@link JsonNode} rather than by annotating the records: a version payload is a
 * contract with what is stored in the database, and an absent key has to mean "fall back to the previous
 * value", which the field-level binding of a record does not express. A missing section falls back; an
 * explicitly empty array stays empty — those are different intentions and the distinction has to survive the
 * round trip.
 */
public class ConfigPayload {

    public ConfigPayload() {
    }

    public static String toJson(ObjectMapper mapper, ConfigSnapshot snapshot) {
        ObjectNode root = mapper.createObjectNode();

        ArrayNode services = root.putArray("services");
        for (ConfigSnapshot.ServiceDef service : snapshot.services()) {
            ObjectNode node = services.addObject();
            node.put("name", service.name());
            node.put("adapterType", service.adapterType());
            node.put("loadBalancer", service.loadBalancer());
            node.put("enabled", service.enabled());
        }

        ArrayNode instances = root.putArray("instances");
        for (ConfigSnapshot.InstanceDef instance : snapshot.instances()) {
            ObjectNode node = instances.addObject();
            node.put("name", instance.name());
            node.put("service", instance.service());
            node.put("baseUrl", instance.baseUrl());
            node.put("modelName", instance.modelName());
            node.put("weight", instance.weight());
            node.put("enabled", instance.enabled());
            if (instance.healthPath() != null) {
                node.put("healthPath", instance.healthPath());
            }
            ObjectNode headers = node.putObject("headers");
            instance.headers().forEach(headers::put);
        }

        ArrayNode routes = root.putArray("routes");
        for (ConfigSnapshot.RouteDef route : snapshot.routes()) {
            ObjectNode node = routes.addObject();
            node.put("modelAlias", route.modelAlias());
            node.put("service", route.service());
            node.put("priority", route.priority());
            node.put("enabled", route.enabled());
        }

        ArrayNode rateLimits = root.putArray("rateLimits");
        for (RateLimitRule rule : snapshot.rateLimits()) {
            ObjectNode node = rateLimits.addObject();
            node.put("scope", rule.scope());
            node.put("target", rule.target());
            node.put("algorithm", rule.algorithm());
            node.put("limit", rule.limit());
            node.put("windowMs", rule.windowMs());
            node.put("warmupMs", rule.warmupMs());
        }

        ObjectNode tunables = root.putObject("tunables");
        ConfigSnapshot.Tunables t = snapshot.tunables();
        tunables.put("firstTokenTimeoutMs", t.firstTokenTimeoutMs());
        tunables.put("idleTimeoutMs", t.idleTimeoutMs());
        tunables.put("circuitWindowMs", t.circuitWindowMs());
        tunables.put("circuitMinRequests", t.circuitMinRequests());
        tunables.put("circuitFailureRate", t.circuitFailureRate());
        tunables.put("circuitOpenMs", t.circuitOpenMs());
        tunables.put("circuitProbeTimeoutMs", t.circuitProbeTimeoutMs());
        tunables.put("healthIntervalMs", t.healthIntervalMs());
        tunables.put("healthFailureThreshold", t.healthFailureThreshold());
        tunables.put("retryMaxAttempts", t.retryMaxAttempts());

        return root.toString();
    }

    /**
     * Parse a payload. A section that is absent keeps the fallback's value; a section present but empty
     * replaces it with an empty list.
     */
    public static ConfigSnapshot fromJson(ObjectMapper mapper, String json, ConfigSnapshot fallback) {
        JsonNode root;
        try {
            root = json == null || json.isBlank() ? mapper.createObjectNode() : mapper.readTree(json);
        } catch (Exception e) {
            throw new IllegalArgumentException("config payload is not valid JSON", e);
        }
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("config payload must be a JSON object");
        }

        List<ConfigSnapshot.ServiceDef> services = root.has("services")
                ? readServices(root.path("services"))
                : fallback.services();
        List<ConfigSnapshot.InstanceDef> instances = root.has("instances")
                ? readInstances(root.path("instances"))
                : fallback.instances();
        List<ConfigSnapshot.RouteDef> routes = root.has("routes")
                ? readRoutes(root.path("routes"))
                : fallback.routes();
        List<RateLimitRule> rateLimits = root.has("rateLimits")
                ? readRateLimits(root.path("rateLimits"))
                : fallback.rateLimits();
        ConfigSnapshot.Tunables tunables = root.has("tunables")
                ? readTunables(root.path("tunables"), fallback.tunables())
                : fallback.tunables();

        return new ConfigSnapshot(services, instances, routes, tunables, rateLimits);
    }

    private static List<ConfigSnapshot.ServiceDef> readServices(JsonNode node) {
        List<ConfigSnapshot.ServiceDef> out = new ArrayList<>();
        for (JsonNode item : node) {
            out.add(new ConfigSnapshot.ServiceDef(
                    item.path("name").asText(""),
                    item.path("adapterType").asText("openai"),
                    item.path("loadBalancer").asText("swrr"),
                    item.path("enabled").asBoolean(true)));
        }
        return out;
    }

    private static List<ConfigSnapshot.InstanceDef> readInstances(JsonNode node) {
        List<ConfigSnapshot.InstanceDef> out = new ArrayList<>();
        for (JsonNode item : node) {
            Map<String, String> headers = new java.util.LinkedHashMap<>();
            JsonNode headersNode = item.path("headers");
            headersNode.fields().forEachRemaining(e -> headers.put(e.getKey(), e.getValue().asText()));
            out.add(new ConfigSnapshot.InstanceDef(
                    item.path("name").asText(""),
                    item.path("service").asText(""),
                    item.path("baseUrl").asText(""),
                    item.path("modelName").asText(""),
                    item.path("weight").asInt(1),
                    item.path("enabled").asBoolean(true),
                    item.hasNonNull("healthPath") ? item.path("healthPath").asText() : null,
                    headers));
        }
        return out;
    }

    private static List<ConfigSnapshot.RouteDef> readRoutes(JsonNode node) {
        List<ConfigSnapshot.RouteDef> out = new ArrayList<>();
        for (JsonNode item : node) {
            out.add(new ConfigSnapshot.RouteDef(
                    item.path("modelAlias").asText(""),
                    item.path("service").asText(""),
                    item.path("priority").asInt(0),
                    item.path("enabled").asBoolean(true)));
        }
        return out;
    }

    private static List<RateLimitRule> readRateLimits(JsonNode node) {
        List<RateLimitRule> out = new ArrayList<>();
        for (JsonNode item : node) {
            long limit = item.path("limit").asLong(0);
            if (limit <= 0) {
                continue;
            }
            out.add(new RateLimitRule(
                    item.path("scope").asText("instance"),
                    item.path("target").asText("*"),
                    item.path("algorithm").asText("sliding-window"),
                    limit,
                    item.path("windowMs").asLong(1_000),
                    item.path("warmupMs").asLong(0)));
        }
        return out;
    }

    private static ConfigSnapshot.Tunables readTunables(JsonNode node, ConfigSnapshot.Tunables fallback) {
        return new ConfigSnapshot.Tunables(
                node.hasNonNull("firstTokenTimeoutMs")
                        ? node.path("firstTokenTimeoutMs").asLong() : fallback.firstTokenTimeoutMs(),
                node.hasNonNull("idleTimeoutMs")
                        ? node.path("idleTimeoutMs").asLong() : fallback.idleTimeoutMs(),
                node.hasNonNull("circuitWindowMs")
                        ? node.path("circuitWindowMs").asLong() : fallback.circuitWindowMs(),
                node.hasNonNull("circuitMinRequests")
                        ? node.path("circuitMinRequests").asInt() : fallback.circuitMinRequests(),
                node.hasNonNull("circuitFailureRate")
                        ? node.path("circuitFailureRate").asDouble() : fallback.circuitFailureRate(),
                node.hasNonNull("circuitOpenMs")
                        ? node.path("circuitOpenMs").asLong() : fallback.circuitOpenMs(),
                node.hasNonNull("circuitProbeTimeoutMs")
                        ? node.path("circuitProbeTimeoutMs").asLong() : fallback.circuitProbeTimeoutMs(),
                node.hasNonNull("healthIntervalMs")
                        ? node.path("healthIntervalMs").asLong() : fallback.healthIntervalMs(),
                node.hasNonNull("healthFailureThreshold")
                        ? node.path("healthFailureThreshold").asInt() : fallback.healthFailureThreshold(),
                node.hasNonNull("retryMaxAttempts")
                        ? node.path("retryMaxAttempts").asInt() : fallback.retryMaxAttempts());
    }
}
