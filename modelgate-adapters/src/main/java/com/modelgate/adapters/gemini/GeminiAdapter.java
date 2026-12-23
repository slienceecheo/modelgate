package com.modelgate.adapters.gemini;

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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The {@code gemini} protocol: {@code POST /v1beta/models/{model}:generateContent} (or
 * {@code :streamGenerateContent?alt=sse}).
 *
 * <p>Shape differences absorbed here: the model name is part of the path rather than the body; roles are
 * {@code user} and {@code model} (a caller's {@code assistant} becomes {@code model}); a system prompt is a
 * separate {@code systemInstruction}; and the streaming response is one candidate object per SSE event with no
 * {@code [DONE]} terminator — the stream ends when a frame carries a {@code finishReason}, or when the connection
 * closes.
 */
@Component
public class GeminiAdapter implements ProtocolAdapter {

    private final ObjectMapper mapper;

    public GeminiAdapter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public String type() {
        return "gemini";
    }

    @Override
    public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
        String model = instance.modelName() == null ? request.model() : instance.modelName();
        String path = "/v1beta/models/" + model
                + (request.stream() ? ":streamGenerateContent" : ":generateContent");

        ObjectNode body = mapper.createObjectNode();

        StringBuilder system = new StringBuilder();
        ArrayNode contents = body.putArray("contents");
        for (CanonicalChatRequest.Message message : request.messages()) {
            String role = message.role() == null ? "user" : message.role();
            String text = message.content() == null ? "" : message.content();
            if ("system".equals(role)) {
                if (system.length() > 0) {
                    system.append('\n');
                }
                system.append(text);
                continue;
            }
            ObjectNode content = contents.addObject();
            content.put("role", "assistant".equals(role) ? "model" : role);
            content.putArray("parts").addObject().put("text", text);
        }
        if (system.length() > 0) {
            body.putObject("systemInstruction").putArray("parts").addObject().put("text", system.toString());
        }

        ObjectNode config = body.putObject("generationConfig");
        if (request.temperature() != null) {
            config.put("temperature", request.temperature());
        }
        if (request.topP() != null) {
            config.put("topP", request.topP());
        }
        if (request.maxTokens() != null) {
            config.put("maxOutputTokens", request.maxTokens());
        }
        if (request.stop() != null && !request.stop().isEmpty()) {
            ArrayNode stop = config.putArray("stopSequences");
            request.stop().forEach(stop::add);
        }

        Map<String, String> headers = new LinkedHashMap<>(instance.headers());
        headers.putIfAbsent("Content-Type", "application/json");

        String query = request.stream() ? "alt=sse" : null;
        return new UpstreamRequest(AdapterUrls.join(instance.baseUrl(), path, query), headers, body.toString());
    }

    @Override
    public CanonicalChatResponse decode(UpstreamResponse response) {
        try {
            JsonNode root = mapper.readTree(response.body() == null ? "{}" : response.body());
            JsonNode candidate = root.path("candidates").path(0);
            JsonNode usage = root.path("usageMetadata");
            return new CanonicalChatResponse(
                    com.modelgate.adapters.support.StreamIds.next(),
                    root.path("modelVersion").asText(""),
                    textOf(candidate.path("content").path("parts")),
                    candidate.path("finishReason").asText("STOP"),
                    new TokenUsage(usage.path("promptTokenCount").asInt(0),
                            usage.path("candidatesTokenCount").asInt(0)));
        } catch (Exception e) {
            throw new IllegalStateException("cannot decode gemini response", e);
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
                    .filter(payload -> !payload.equals("[") && !payload.equals("]") && !payload.equals(","))
                    .takeWhile(payload -> !finished.get())
                    .flatMap(payload -> Flux.fromIterable(parseChunk(payload, finished, streamId)));
        });
    }

    private List<CanonicalStreamChunk> parseChunk(String payload, AtomicBoolean finished, String streamId) {
        JsonNode root;
        try {
            root = mapper.readTree(payload);
        } catch (Exception e) {
            return List.of();
        }
        if (root == null || !root.isObject()) {
            return List.of();
        }

        JsonNode candidate = root.path("candidates").path(0);
        String text = textOf(candidate.path("content").path("parts"));
        String finishReason = candidate.hasNonNull("finishReason")
                ? candidate.path("finishReason").asText() : null;
        JsonNode usageNode = root.path("usageMetadata");
        TokenUsage usage = usageNode.isObject()
                ? new TokenUsage(usageNode.path("promptTokenCount").asInt(0),
                        usageNode.path("candidatesTokenCount").asInt(0))
                : null;

        if (text.isEmpty() && finishReason == null && usage == null) {
            return List.of();
        }
        if (finishReason != null) {
            finished.set(true);
        }
        return List.of(new CanonicalStreamChunk(streamId, "", null,
                text.isEmpty() ? null : text, finishReason, usage));
    }

    private static String textOf(JsonNode parts) {
        StringBuilder text = new StringBuilder();
        if (parts != null && parts.isArray()) {
            for (JsonNode part : parts) {
                if (part.hasNonNull("text")) {
                    text.append(part.path("text").asText(""));
                }
            }
        }
        return text.toString();
    }
}
