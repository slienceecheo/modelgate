package com.modelgate.spi;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * Provider-neutral chat request. Every inbound OpenAI-compatible request is normalised into this shape,
 * and every outbound protocol adapter encodes from it.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record CanonicalChatRequest(
        String model,
        List<Message> messages,
        boolean stream,
        boolean includeUsage,
        Double temperature,
        Double topP,
        Integer maxTokens,
        List<String> stop) {

    public CanonicalChatRequest {
        messages = messages == null ? List.of() : List.copyOf(messages);
        stop = stop == null ? null : List.copyOf(stop);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record Message(String role, String content) {
    }
}
