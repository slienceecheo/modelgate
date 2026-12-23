package com.modelgate.observe.admin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.observe.CallRecord;
import com.modelgate.observe.CallRecordRepository;
import com.modelgate.observe.ModelPrice;
import com.modelgate.observe.PricingService;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * Read-mostly observability API: call history pages and the price list.
 *
 * <p>JDBC is blocking, so every handler runs its database work on the bounded-elastic scheduler rather than the
 * Netty event loop. The admin API is low-traffic, but the event loop is shared with the data plane — a slow
 * query here would show up as data-plane latency.
 */
@RestController
public class ObservabilityController {

    private final CallRecordRepository calls;
    private final PricingService pricing;
    private final ObjectMapper mapper;

    public ObservabilityController(CallRecordRepository calls, PricingService pricing, ObjectMapper mapper) {
        this.calls = calls;
        this.pricing = pricing;
        this.mapper = mapper;
    }

    @GetMapping("/admin/api/calls")
    public Mono<Void> calls(@RequestParam(name = "offset", defaultValue = "0") int offset,
            @RequestParam(name = "limit", defaultValue = "50") int limit,
            ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            List<CallRecord> page = calls.page(offset, Math.min(Math.max(1, limit), 200));
            ObjectNode root = mapper.createObjectNode();
            ArrayNode records = root.putArray("records");
            for (CallRecord record : page) {
                ObjectNode node = records.addObject();
                node.put("requestId", record.requestId());
                node.put("apiKeyId", record.apiKeyId());
                node.put("model", record.model());
                node.put("instanceName", record.instanceName());
                node.put("adapterType", record.adapterType());
                node.put("stream", record.stream());
                node.put("status", record.status());
                node.put("promptTokens", record.promptTokens());
                node.put("completionTokens", record.completionTokens());
                node.put("cost", record.cost() == null ? "0" : record.cost().toPlainString());
                node.put("currency", record.currency());
                node.put("ttftMs", record.ttftMs());
                node.put("durationMs", record.durationMs());
                node.put("errorCode", record.errorCode());
                node.put("createdAt", record.createdAt() == null ? null : record.createdAt().toString());
            }
            root.put("total", calls.count());
            root.put("totalCost", calls.totalCost().toPlainString());
            return root;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(root -> write(response, HttpStatus.OK, root));
    }

    @GetMapping("/admin/api/pricing")
    public Mono<Void> listPricing(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ArrayNode array = mapper.createArrayNode();
            // Prices live in an in-memory map; no database read is needed here.
            pricing.all().forEach(price -> {
                ObjectNode node = array.addObject();
                node.put("model", price.model());
                node.put("inputPerMtok", price.inputPerMtok().toPlainString());
                node.put("outputPerMtok", price.outputPerMtok().toPlainString());
                node.put("currency", price.currency());
            });
            return array;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(array -> write(response, HttpStatus.OK, array));
    }

    @PutMapping("/admin/api/pricing/{model}")
    public Mono<Void> upsertPricing(@PathVariable("model") String model,
            @RequestBody(required = false) String body, ServerHttpResponse response) {
        JsonNode parsed;
        try {
            parsed = body == null || body.isBlank() ? mapper.createObjectNode() : mapper.readTree(body);
        } catch (Exception e) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "payload is not valid JSON");
        }
        if (!parsed.isObject()) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "payload must be a JSON object");
        }
        if (!parsed.hasNonNull("inputPerMtok") || !parsed.hasNonNull("outputPerMtok")) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload",
                    "inputPerMtok and outputPerMtok are required");
        }
        if (!parsed.path("inputPerMtok").isNumber() || !parsed.path("outputPerMtok").isNumber()) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload",
                    "inputPerMtok and outputPerMtok must be numbers");
        }

        BigDecimal input = parsed.path("inputPerMtok").decimalValue();
        BigDecimal output = parsed.path("outputPerMtok").decimalValue();
        if (input.signum() < 0 || output.signum() < 0) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "prices must not be negative");
        }
        String currency = parsed.path("currency").asText("USD");

        return Mono.fromCallable(() -> {
            pricing.upsert(new ModelPrice(model, input, output, currency));
            ObjectNode root = mapper.createObjectNode();
            root.put("model", model);
            return root;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(root -> write(response, HttpStatus.CREATED, root));
    }

    private Mono<Void> write(ServerHttpResponse response, HttpStatus status, JsonNode body) {
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
        return response.writeWith(Mono.just(response.bufferFactory().wrap(bytes)));
    }

    private Mono<Void> error(ServerHttpResponse response, HttpStatus status, String code, String message) {
        ObjectNode root = mapper.createObjectNode();
        ObjectNode error = root.putObject("error");
        error.put("message", message == null ? "" : message);
        error.put("type", "invalid_request_error");
        error.put("code", code);
        return write(response, status, root);
    }
}
