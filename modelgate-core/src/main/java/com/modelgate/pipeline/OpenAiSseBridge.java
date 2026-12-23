package com.modelgate.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.TokenUsage;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;

import java.time.Instant;

/**
 * Renders canonical chunks as OpenAI-compatible server-sent events.
 *
 * <p>The terminal {@code [DONE]} frame is appended unconditionally: clients such as the official OpenAI SDK
 * treat a stream that ends without it as truncated, and an upstream that closes cleanly without a
 * {@code finish_reason} is still a finished stream as far as the caller is concerned.
 */
@Component
public class OpenAiSseBridge {

    private static final String DONE_FRAME = "data: [DONE]\n\n";

    private final ObjectMapper mapper;

    public OpenAiSseBridge(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Flux<String> toFrames(Flux<CanonicalStreamChunk> chunks) {
        long created = Instant.now().getEpochSecond();
        return chunks.map(chunk -> frame(chunk, created)).concatWith(Flux.just(DONE_FRAME));
    }

    private String frame(CanonicalStreamChunk chunk, long created) {
        ObjectNode root = mapper.createObjectNode();
        root.put("id", chunk.id() == null ? "" : chunk.id());
        root.put("object", "chat.completion.chunk");
        root.put("created", created);
        root.put("model", chunk.model() == null ? "" : chunk.model());

        ArrayNode choices = root.putArray("choices");
        if (chunk.usage() != null) {
            ObjectNode usage = root.putObject("usage");
            TokenUsage tokens = chunk.usage();
            usage.put("prompt_tokens", tokens.promptTokens());
            usage.put("completion_tokens", tokens.completionTokens());
            usage.put("total_tokens", tokens.totalTokens());
        }
        // A choice and a usage report are independent: some servers attach usage to the chunk that also carries
        // finish_reason, and dropping the choice there would lose the end of the message.
        if (chunk.role() != null || chunk.delta() != null || chunk.finishReason() != null) {
            ObjectNode choice = choices.addObject();
            choice.put("index", 0);
            ObjectNode delta = choice.putObject("delta");
            if (chunk.role() != null) {
                delta.put("role", chunk.role());
            }
            if (chunk.delta() != null) {
                delta.put("content", chunk.delta());
            }
            if (chunk.finishReason() == null) {
                choice.putNull("finish_reason");
            } else {
                choice.put("finish_reason", chunk.finishReason());
            }
        }

        return "data: " + root + "\n\n";
    }
}
