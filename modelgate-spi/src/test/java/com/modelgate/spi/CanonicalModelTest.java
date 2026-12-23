package com.modelgate.spi;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CanonicalModelTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void chatRequestRoundTripsThroughJson() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest(
                "gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "你好")),
                true, true, 0.7, 1.0, 256, List.of("\n\n"));

        String serialized = mapper.writeValueAsString(request);

        assertEquals(request, mapper.readValue(serialized, CanonicalChatRequest.class));
    }

    @Test
    void tokenUsageTotals() {
        assertEquals(150, new TokenUsage(100, 50).totalTokens());
    }
}
