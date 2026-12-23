package com.modelgate.adapters.anthropic;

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
import java.util.concurrent.atomic.AtomicReference;

/**
 * The {@code anthropic} protocol: {@code POST /v1/messages}.
 *
 * <p>Two shape differences from OpenAI that the adapter absorbs so the core never sees them: system prompts are
 * a top-level {@code system} field rather than a message role, and {@code max_tokens} is required (the adapter
 * supplies 1024 when the caller did not). Streaming events are typed ({@code content_block_delta},
 * {@code message_delta}, ...) and terminate on {@code message_stop}, which is not a {@code [DONE]} marker.
 */
@Component
public class AnthropicAdapter implements ProtocolAdapter {

    private static final String MESSAGES_PATH = "/v1/messages";
    private static final String ANTHROPIC_VERSION = "2023-06-01";
    private static final int DEFAULT_MAX_TOKENS = 1024;

    private final ObjectMapper mapper;

    public AnthropicAdapter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public String type() {
        return "anthropic";
    }

    @Override
    public UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance) {
        ObjectNode body = mapper.createObjectNode();
        body.put("model", instance.modelName() == null ? request.model() : instance.modelName());

        StringBuilder system = new StringBuilder();
        ArrayNode messages = body.putArray("messages");
        for (CanonicalChatRequest.Message message : request.messages()) {
            String role = message.role() == null ? "user" : message.role();
            String content = message.content() == null ? "" : message.content();
            if ("system".equals(role)) {
                if (system.length() > 0) {
                    system.append('\n');
                }
                system.append(content);
                continue;
            }
            ObjectNode node = messages.addObject();
            node.put("role", role);
            node.put("content", content);
        }
        if (system.length() > 0) {
            body.put("system", system.toString());
        }

        body.put("max_tokens", request.maxTokens() == null ? DEFAULT_MAX_TOKENS : request.maxTokens());
        body.put("stream", request.stream());
        if (request.temperature() != null) {
            body.put("temperature", request.temperature());
        }
        if (request.topP() != null) {
            body.put("top_p", request.topP());
        }
        if (request.stop() != null && !request.stop().isEmpty()) {
            ArrayNode stop = body.putArray("stop_sequences");
            request.stop().forEach(stop::add);
        }

        Map<String, String> headers = new LinkedHashMap<>(instance.headers());
        headers.putIfAbsent("anthropic-version", ANTHROPIC_VERSION);
        headers.putIfAbsent("Content-Type", "application/json");

        return new UpstreamRequest(AdapterUrls.join(instance.baseUrl(), MESSAGES_PATH), headers, body.toString());
    }

    @Override
    public CanonicalChatResponse decode(UpstreamResponse response) {
        try {
            JsonNode root = mapper.readTree(response.body() == null ? "{}" : response.body());
            JsonNode usage = root.path("usage");
            return new CanonicalChatResponse(
                    root.path("id").asText(""),
                    root.path("model").asText(""),
                    textOf(root.path("content")),
                    root.path("stop_reason").asText("stop"),
                    new TokenUsage(usage.path("input_tokens").asInt(0), usage.path("output_tokens").asInt(0)));
        } catch (Exception e) {
            throw new IllegalStateException("cannot decode anthropic response", e);
        }
    }

    @Override
    public Flux<CanonicalStreamChunk> decodeStream(Flux<String> upstreamPayloads) {
        return Flux.defer(() -> {
            StreamState state = new StreamState();
            return upstreamPayloads
                    .map(payload -> payload == null ? "" : payload.trim())
                    .filter(payload -> !payload.isEmpty())
                    .takeWhile(payload -> !state.stopped.get())
                    .flatMap(payload -> Flux.fromIterable(parseEvent(payload, state)));
        });
    }

    /**
     * Turn one Anthropic event into zero or more canonical chunks. Unparseable payloads and event types this
     * adapter does not model (ping, content_block_start, ...) yield nothing and do not end the stream; only
     * {@code message_stop} terminates it.
     */
    private List<CanonicalStreamChunk> parseEvent(String payload, StreamState state) {
        JsonNode root;
        try {
            root = mapper.readTree(payload);
        } catch (Exception e) {
            return List.of();
        }
        if (root == null || !root.isObject()) {
            return List.of();
        }

        String type = root.path("type").asText("");
        switch (type) {
            case "message_start": {
                JsonNode message = root.path("message");
                state.id.set(message.path("id").asText(""));
                state.model.set(message.path("model").asText(""));
                state.promptTokens.set(message.path("usage").path("input_tokens").asInt(0));
                return List.of(new CanonicalStreamChunk(state.id.get(), state.model.get(),
                        "assistant", null, null, null));
            }
            case "content_block_delta": {
                String text = root.path("delta").path("text").asText(null);
                if (text == null) {
                    return List.of();
                }
                return List.of(new CanonicalStreamChunk(state.id.get(), state.model.get(),
                        null, text, null, null));
            }
            case "message_delta": {
                String stopReason = root.path("delta").path("stop_reason").asText(null);
                int outputTokens = root.path("usage").path("output_tokens").asInt(0);
                TokenUsage usage = new TokenUsage(state.promptTokens.get(), outputTokens);
                return List.of(new CanonicalStreamChunk(state.id.get(), state.model.get(),
                        null, null, stopReason == null ? "stop" : stopReason, usage));
            }
            case "message_stop":
                state.stopped.set(true);
                return List.of();
            default:
                return List.of();
        }
    }

    private static String textOf(JsonNode contentBlocks) {
        StringBuilder text = new StringBuilder();
        if (contentBlocks.isArray()) {
            for (JsonNode block : contentBlocks) {
                if ("text".equals(block.path("type").asText(""))) {
                    text.append(block.path("text").asText(""));
                }
            }
        }
        return text.toString();
    }

    private static final class StreamState {
        private final AtomicBoolean stopped = new AtomicBoolean(false);
        private final AtomicReference<String> id = new AtomicReference<>("");
        private final AtomicReference<String> model = new AtomicReference<>("");
        private final AtomicReference<Integer> promptTokens = new AtomicReference<>(0);
    }
}
