package com.modelgate.control.admin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.access.ApiKeyIdentity;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.charset.StandardCharsets;

/**
 * Register and list API keys.
 *
 * <p>The raw key is hashed on arrival and never stored — the table keeps the same 16-hex-character identity the
 * rate limiter uses ({@link ApiKeyIdentity}), so a key registered here is recognisable to the limiter's
 * {@code api_key}-scoped rules. The response returns that identity, not the secret.
 */
@RestController
public class ApiKeyAdminController {

    /** Mirrors {@code api_key.name VARCHAR(128)}; a longer name would be a database error, not a client 400. */
    private static final int NAME_MAX_LENGTH = 128;

    private final ApiKeyRepository repository;
    private final ObjectMapper mapper;
    private final com.modelgate.access.ApiKeyGate gate;

    public ApiKeyAdminController(ApiKeyRepository repository, ObjectMapper mapper,
            com.modelgate.access.ApiKeyGate gate) {
        this.repository = repository;
        this.mapper = mapper;
        this.gate = gate;
    }

    @GetMapping("/admin/api/apikeys")
    public Mono<Void> list(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ArrayNode array = mapper.createArrayNode();
            for (ApiKeyRepository.ApiKeyRow row : repository.list()) {
                ObjectNode node = array.addObject();
                node.put("id", row.id());
                node.put("keyHash", row.keyHash());
                node.put("name", row.name());
                node.put("enabled", row.enabled());
            }
            return array;
        })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(array -> write(response, HttpStatus.OK, array));
    }

    /**
     * Register a key. Body: {@code {"name": "...", "key": "..."}}. The key is hashed before storage; a request
     * without a key is rejected rather than storing a placeholder.
     *
     * <p>The body is taken as bytes and decoded as UTF-8 here, rather than bound to a {@code String}. A
     * {@code String} parameter is decoded with whatever charset the caller declared — or with none, in which
     * case the bytes are reinterpreted under the default — so a client that posts UTF-8 with
     * {@code Content-Type: text/plain} would either 500 or store mojibake in {@code name}. Fixing the charset
     * to UTF-8 makes the result independent of the request's declared type.
     */
    @PostMapping("/admin/api/apikeys")
    public Mono<Void> create(@RequestBody(required = false) byte[] body, ServerHttpResponse response) {
        JsonNode parsed;
        try {
            parsed = body == null || body.length == 0
                    ? mapper.createObjectNode()
                    : mapper.readTree(new String(body, StandardCharsets.UTF_8));
        } catch (Exception e) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "payload is not valid JSON");
        }
        String name = parsed.path("name").asText("").trim();
        String key = parsed.path("key").asText("");
        if (name.isBlank() || key.isBlank()) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "name and key are required");
        }
        if (name.length() > NAME_MAX_LENGTH) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload",
                    "name must be at most " + NAME_MAX_LENGTH + " characters");
        }

        String keyHash = ApiKeyIdentity.of(key);
        return Mono.fromCallable(() -> repository.create(keyHash, name))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(created -> {
                    if (created.isEmpty()) {
                        return error(response, HttpStatus.CONFLICT, "duplicate_key", "this key is already registered");
                    }
                    ApiKeyRepository.ApiKeyRow row = created.get();
                    // A key registered here is usable on the data plane at once: the allow-list is a snapshot
                    // refreshed on every admin write, not a per-request database lookup.
                    gate.refresh();
                    ObjectNode out = mapper.createObjectNode();
                    out.put("id", row.id());
                    out.put("keyHash", row.keyHash());
                    out.put("name", row.name());
                    out.put("enabled", row.enabled());
                    return write(response, HttpStatus.CREATED, out);
                });
    }

    @DeleteMapping("/admin/api/apikeys/{id}")
    public Mono<Void> delete(@org.springframework.web.bind.annotation.PathVariable("id") long id,
            ServerHttpResponse response) {
        return Mono.fromCallable(() -> repository.delete(id))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(deleted -> {
                    if (deleted == 0) {
                        return error(response, HttpStatus.NOT_FOUND, "unknown_key", "no such api key: " + id);
                    }
                    gate.refresh();
                    response.setStatusCode(HttpStatus.NO_CONTENT);
                    return Mono.empty();
                });
    }

    private Mono<Void> write(ServerHttpResponse response, HttpStatus status,
            com.fasterxml.jackson.databind.JsonNode body) {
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
