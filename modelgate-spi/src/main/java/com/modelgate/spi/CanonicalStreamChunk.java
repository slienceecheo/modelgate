package com.modelgate.spi;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record CanonicalStreamChunk(
        String id,
        String model,
        String role,
        String delta,
        String finishReason,
        TokenUsage usage) {
}
