package com.modelgate.control.admin;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.control.ConfigBroadcaster;
import com.modelgate.control.ConfigPayload;
import com.modelgate.control.ConfigService;
import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.ConfigSubscriber;
import com.modelgate.control.ConfigVersionRepository;
import com.modelgate.control.SnapshotHolder;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;

/**
 * The control-plane HTTP surface: list versions, publish one, roll back, and ask what this replica is running.
 *
 * <p>Publishing and rolling back both broadcast after the database write. The order matters: a replica that
 * hears the message loads the newest row itself, so the row has to exist before anyone is told about it.
 *
 * <p>Created-by is derived from the admin token rather than taken from the body: the body is the configuration,
 * and letting it name its own author would make the audit trail self-reported.
 */
@RestController
public class ConfigAdminController {

    private final ConfigService service;
    private final ConfigVersionRepository repository;
    private final ConfigSubscriber subscriber;
    private final ConfigBroadcaster broadcaster;
    private final SnapshotHolder holder;
    private final ObjectMapper mapper;

    public ConfigAdminController(ConfigService service, ConfigVersionRepository repository,
            ConfigSubscriber subscriber, ConfigBroadcaster broadcaster, SnapshotHolder holder,
            ObjectMapper mapper) {
        this.service = service;
        this.repository = repository;
        this.subscriber = subscriber;
        this.broadcaster = broadcaster;
        this.holder = holder;
        this.mapper = mapper;
    }

    @GetMapping("/admin/api/versions")
    public Mono<Void> versions(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            List<ConfigVersionRepository.VersionRow> rows = repository.all();
            int current = service.currentVersion();

            ObjectNode root = mapper.createObjectNode();
            ArrayNode array = root.putArray("versions");
            for (ConfigVersionRepository.VersionRow row : rows) {
                ObjectNode node = array.addObject();
                node.put("version", row.version());
                node.put("description", row.description());
                node.put("createdBy", row.createdBy());
                node.put("createdAt", row.createdAt() == null ? null : row.createdAt().toString());
                node.put("current", row.version() == current);
            }
            return root;
        })
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .flatMap(root -> write(response, HttpStatus.OK, root));
    }

    @GetMapping("/admin/api/applied-version")
    public Mono<Void> appliedVersion(ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            ObjectNode root = mapper.createObjectNode();
            root.put("version", subscriber.appliedVersion());
            root.put("latestInDatabase", service.currentVersion());
            return root;
        })
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .flatMap(root -> write(response, HttpStatus.OK, root));
    }

    /**
     * Publish a new version. The body is a full payload; an optional {@code description} alongside it is read
     * from the same object and removed before parsing so it does not land inside the configuration.
     */
    @PostMapping("/admin/api/versions")
    public Mono<Void> publish(@RequestBody(required = false) String body,
            @org.springframework.web.bind.annotation.RequestHeader(value = "X-Admin-Token",
                    required = false) String adminToken,
            ServerHttpResponse response) {
        JsonNode root;
        try {
            root = body == null || body.isBlank() ? mapper.createObjectNode() : mapper.readTree(body);
        } catch (Exception e) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "payload is not valid JSON");
        }
        if (!root.isObject()) {
            return error(response, HttpStatus.BAD_REQUEST, "invalid_payload", "payload must be a JSON object");
        }

        String description = root.path("description").asText("published via admin api");
        ObjectNode payload = ((ObjectNode) root).deepCopy();
        payload.remove("description");

        return Mono.fromCallable(() -> {
            ConfigSnapshot snapshot = ConfigPayload.fromJson(mapper, payload.toString(), holder.current());
            int version = service.publish(snapshot, description, createdBy(adminToken));
            broadcaster.publish(version);

            ObjectNode out = mapper.createObjectNode();
            out.put("appliedVersion", version);
            return out;
        })
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .flatMap(out -> write(response, HttpStatus.CREATED, out));
    }

    @PostMapping("/admin/api/versions/{version}/rollback")
    public Mono<Void> rollback(@PathVariable("version") int version,
            @org.springframework.web.bind.annotation.RequestHeader(value = "X-Admin-Token",
                    required = false) String adminToken,
            ServerHttpResponse response) {
        return Mono.fromCallable(() -> {
            try {
                int applied = service.rollbackTo(version, createdBy(adminToken));
                broadcaster.publish(applied);
                ObjectNode out = mapper.createObjectNode();
                out.put("appliedVersion", applied);
                return out;
            } catch (IllegalArgumentException e) {
                return errorBody("unknown_version", e.getMessage());
            }
        })
                .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                .flatMap(out -> {
                    boolean failed = out.has("error");
                    return write(response, failed ? HttpStatus.BAD_REQUEST : HttpStatus.OK, out);
                });
    }

    private ObjectNode errorBody(String code, String message) {
        ObjectNode root = mapper.createObjectNode();
        ObjectNode error = root.putObject("error");
        error.put("message", message == null ? "" : message);
        error.put("type", "invalid_request_error");
        error.put("code", code);
        return root;
    }

    /** Stable, non-reversible identity for the audit trail; the token itself never reaches the database. */
    private String createdBy(String adminToken) {
        if (adminToken == null || adminToken.isBlank()) {
            return "anonymous";
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(adminToken.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (int i = 0; i < 4; i++) {
                sb.append(String.format("%02x", digest[i]));
            }
            return "admin:" + sb;
        } catch (Exception e) {
            return "anonymous";
        }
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
        error.put("type", status.is5xxServerError() ? "server_error" : "invalid_request_error");
        error.put("code", code);
        return write(response, status, root);
    }
}
