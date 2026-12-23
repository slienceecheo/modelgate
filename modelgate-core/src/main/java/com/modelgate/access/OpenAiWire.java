package com.modelgate.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.TokenUsage;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * The wire format clients speak: OpenAI chat completions in, OpenAI chat completions out.
 *
 * <p>Request parsing is deliberately strict about the shape of {@code content}. A multimodal content array is
 * rejected with a clear message instead of being silently flattened, because flattening would send the model
 * something the caller never wrote.
 */
@Component
public class OpenAiWire {

    private final ObjectMapper mapper;

    public OpenAiWire(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public CanonicalChatRequest parseRequest(JsonNode body) {
        if (body == null || !body.isObject()) {
            throw new InvalidRequestException("request body must be a JSON object");
        }

        String model = body.path("model").asText("");
        if (model.isBlank()) {
            throw new InvalidRequestException("model is required");
        }

        JsonNode messagesNode = body.path("messages");
        if (!messagesNode.isArray() || messagesNode.isEmpty()) {
            throw new InvalidRequestException("messages must be a non-empty array");
        }

        List<CanonicalChatRequest.Message> messages = new ArrayList<>();
        for (JsonNode messageNode : messagesNode) {
            String role = messageNode.path("role").asText("user");
            JsonNode contentNode = messageNode.path("content");
            if (!contentNode.isTextual()) {
                throw new InvalidRequestException(
                        "message content must be a string; multimodal content parts are not supported");
            }
            messages.add(new CanonicalChatRequest.Message(role, contentNode.asText()));
        }

        boolean stream = body.path("stream").asBoolean(false);
        boolean includeUsage = body.path("stream_options").path("include_usage").asBoolean(false);

        return new CanonicalChatRequest(
                model,
                messages,
                stream,
                includeUsage,
                body.hasNonNull("temperature") ? body.path("temperature").asDouble() : null,
                body.hasNonNull("top_p") ? body.path("top_p").asDouble() : null,
                body.hasNonNull("max_tokens") ? body.path("max_tokens").asInt() : null,
                parseStop(body.path("stop")));
    }

    public ObjectNode formatResponse(CanonicalChatResponse response) {
        ObjectNode root = mapper.createObjectNode();
        root.put("id", response.id() == null ? "" : response.id());
        root.put("object", "chat.completion");
        root.put("created", Instant.now().getEpochSecond());
        root.put("model", response.model() == null ? "" : response.model());

        ArrayNode choices = root.putArray("choices");
        ObjectNode choice = choices.addObject();
        choice.put("index", 0);
        ObjectNode message = choice.putObject("message");
        message.put("role", "assistant");
        message.put("content", response.content() == null ? "" : response.content());
        choice.put("finish_reason", response.finishReason() == null ? "stop" : response.finishReason());

        TokenUsage usage = response.usage() == null ? new TokenUsage(0, 0) : response.usage();
        ObjectNode usageNode = root.putObject("usage");
        usageNode.put("prompt_tokens", usage.promptTokens());
        usageNode.put("completion_tokens", usage.completionTokens());
        usageNode.put("total_tokens", usage.totalTokens());

        return root;
    }

    private static List<String> parseStop(JsonNode node) {
        if (node.isTextual()) {
            return List.of(node.asText());
        }
        if (!node.isArray()) {
            return null;
        }
        List<String> stop = new ArrayList<>();
        node.forEach(item -> {
            if (item.isTextual()) {
                stop.add(item.asText());
            }
        });
        return stop.isEmpty() ? null : stop;
    }
}
