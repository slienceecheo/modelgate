package com.modelgate.adapters.ollama;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.adapters.support.AdapterUrls;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.ProtocolAdapter;
import com.modelgate.spi.TokenUsage;
import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The {@code ollama} protocol: {@code POST /api/chat}.
 *
 * <p>Its streaming format is NDJSON rather than SSE — one JSON object per line. The last line carries
 * {@code done:true} together with the eval counts; that line is the terminator, and everything after it is
 * ignored. Blank lines and unparseable lines are skipped without ending the stream, which matters here because
 * a newline-separated stream is far likelier to contain a blank one.
 */
@Component
public class OllamaAdapter implements ProtocolAdapter {

    private static final String CHAT_PATH = "/api/chat";

    private final ObjectMapper mapper;

    public OllamaAdapter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public String type() {
        return "ollama";
    }

    @Override
    public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
        ObjectNode body = mapper.createObjectNode();
        body.put("model", instance.modelName() == null ? request.model() : instance.modelName());

        ArrayNode messages = body.putArray("messages");
        for (CanonicalChatRequest.Message message : request.messages()) {
            ObjectNode node = messages.addObject();
            node.put("role", message.role() == null ? "user" : message.role());
            node.put("content", message.content() == null ? "" : message.content());
        }
        body.put("stream", request.stream());

        ObjectNode options = body.putObject("options");
        if (request.temperature() != null) {
            options.put("temperature", request.temperature());
        }
        if (request.topP() != null) {
            options.put("top_p", request.topP());
        }
        if (request.maxTokens() != null) {
            options.put("num_predict", request.maxTokens());
        }
        if (request.stop() != null && !request.stop().isEmpty()) {
            ArrayNode stop = body.putArray("stop");
            request.stop().forEach(stop::add);
        }

        Map<String, String> headers = new LinkedHashMap<>(instance.headers());
        headers.putIfAbsent("Content-Type", "application/json");

        return new UpstreamRequest(AdapterUrls.join(instance.baseUrl(), CHAT_PATH), headers, body.toString());
    }

    @Override
    public CanonicalChatResponse decode(UpstreamResponse response) {
        try {
            JsonNode root = mapper.readTree(response.body() == null ? "{}" : response.body());
            JsonNode message = root.path("message");
            return new CanonicalChatResponse(
                    com.modelgate.adapters.support.StreamIds.next(),
                    root.path("model").asText(""),
                    message.path("content").asText(""),
                    "stop",
                    new TokenUsage(root.path("prompt_eval_count").asInt(0),
                            root.path("eval_count").asInt(0)));
        } catch (Exception e) {
            throw new IllegalStateException("cannot decode ollama response", e);
        }
    }

    @Override
    public Flux<CanonicalStreamChunk> decodeStream(Flux<String> upstreamPayloads) {
        return Flux.defer(() -> {
            AtomicBoolean finished = new AtomicBoolean(false);
            String streamId = com.modelgate.adapters.support.StreamIds.next();
            return upstreamPayloads
                    .map(payload -> payload == null ? "" : payload.trim())
                    .filter(payload -> !payload.isEmpty())
                    .takeWhile(payload -> !finished.get())
                    .flatMap(payload -> Flux.fromIterable(parseLine(payload, finished, streamId)));
        });
    }

    private List<CanonicalStreamChunk> parseLine(String line, AtomicBoolean finished, String streamId) {
        JsonNode root;
        try {
            root = mapper.readTree(line);
        } catch (Exception e) {
            return List.of();
        }
        if (root == null || !root.isObject()) {
            return List.of();
        }

        String model = root.path("model").asText("");
        JsonNode message = root.path("message");
        String role = message.hasNonNull("role") ? message.path("role").asText() : null;
        String content = message.hasNonNull("content") ? message.path("content").asText() : null;
        boolean done = root.path("done").asBoolean(false);

        if (done) {
            finished.set(true);
            return List.of(new CanonicalStreamChunk(streamId, model, role, content, "stop",
                    new TokenUsage(root.path("prompt_eval_count").asInt(0),
                            root.path("eval_count").asInt(0))));
        }

        if (role == null && (content == null || content.isEmpty())) {
            return List.of();
        }
        return List.of(new CanonicalStreamChunk(streamId, model, role, content, null, null));
    }
}
