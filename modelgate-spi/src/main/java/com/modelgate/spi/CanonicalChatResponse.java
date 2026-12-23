package com.modelgate.spi;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CanonicalChatResponse(
        String id,
        String model,
        String content,
        String finishReason,
        TokenUsage usage) {
}
