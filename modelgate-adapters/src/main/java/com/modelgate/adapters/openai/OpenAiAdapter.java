package com.modelgate.adapters.openai;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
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

import java.util.Map;

/**
 * The {@code openai} protocol: every endpoint that accepts the OpenAI chat-completions wire format
 * (vLLM, LM Studio, LocalAI, OpenRouter, and the hosted API itself).
 */
@Component
public class OpenAiAdapter implements ProtocolAdapter {

    private static final String CHAT_PATH = "/v1/chat/completions";

    private final ObjectMapper mapper;

    public OpenAiAdapter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public String type() {
        return "openai";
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
        if (request.stream() && request.includeUsage()) {
            body.putObject("stream_options").put("include_usage", true);
        }
        if (request.temperature() != null) {
            body.put("temperature", request.temperature());
        }
        if (request.topP() != null) {
            body.put("top_p", request.topP());
        }
        if (request.maxTokens() != null) {
            body.put("max_tokens", request.maxTokens());
        }
        if (request.stop() != null && !request.stop().isEmpty()) {
            ArrayNode stop = body.putArray("stop");
            request.stop().forEach(stop::add);
        }

        Map<String, String> headers = new java.util.LinkedHashMap<>(instance.headers());
        headers.putIfAbsent("Content-Type", "application/json");

        return new UpstreamRequest(joinUrl(instance.baseUrl(), CHAT_PATH), headers, body.toString());
    }

    @Override
    public CanonicalChatResponse decode(UpstreamResponse response) {
        try {
            JsonNode root = mapper.readTree(response.body() == null ? "{}" : response.body());
            JsonNode choice = root.path("choices").path(0);
            JsonNode usage = root.path("usage");
            return new CanonicalChatResponse(
                    root.path("id").asText(""),
                    root.path("model").asText(""),
                    choice.path("message").path("content").asText(""),
                    choice.path("finish_reason").asText("stop"),
                    new TokenUsage(usage.path("prompt_tokens").asInt(0), usage.path("completion_tokens").asInt(0)));
        } catch (Exception e) {
            throw new IllegalStateException("cannot decode openai response", e);
        }
    }

    @Override
    public Flux<CanonicalStreamChunk> decodeStream(Flux<String> upstreamPayloads) {
        return Flux.error(new UnsupportedOperationException("streaming decode lands in the next task"));
    }

    private static String joinUrl(String baseUrl, String path) {
        String base = baseUrl == null ? "" : baseUrl;
        if (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return base + path;
    }
}
