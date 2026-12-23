package com.modelgate.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OpenAiWireTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiWire wire = new OpenAiWire(mapper);

    @Test
    void parsesFullRequest() throws Exception {
        JsonNode node = mapper.readTree("""
                {"model":"gpt-4o-mini",
                 "messages":[{"role":"system","content":"you are a cat"},{"role":"user","content":"hi"}],
                 "stream":true,"stream_options":{"include_usage":true},
                 "temperature":0.2,"top_p":0.9,"max_tokens":128,"stop":"END"}
                """);

        CanonicalChatRequest request = wire.parseRequest(node);

        assertEquals("gpt-4o-mini", request.model());
        assertEquals(2, request.messages().size());
        assertEquals("you are a cat", request.messages().get(0).content());
        assertTrue(request.stream());
        assertTrue(request.includeUsage());
        assertEquals(0.2, request.temperature());
        assertEquals(0.9, request.topP());
        assertEquals(128, request.maxTokens());
        assertEquals(List.of("END"), request.stop());
    }

    @Test
    void defaultsApplyWhenOptionalFieldsMissing() throws Exception {
        JsonNode node = mapper.readTree(
                "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");

        CanonicalChatRequest request = wire.parseRequest(node);

        assertFalse(request.stream());
        assertFalse(request.includeUsage());
        assertNull(request.temperature());
        assertNull(request.topP());
        assertNull(request.maxTokens());
        assertNull(request.stop());
    }

    @Test
    void missingModelIsRejected() throws Exception {
        JsonNode node = mapper.readTree("{\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}");

        assertThrows(InvalidRequestException.class, () -> wire.parseRequest(node));
    }

    @Test
    void nonTextContentIsRejected() throws Exception {
        JsonNode node = mapper.readTree(
                "{\"model\":\"m\",\"messages\":[{\"role\":\"user\","
                        + "\"content\":[{\"type\":\"text\",\"text\":\"hi\"}]}]}");

        assertThrows(InvalidRequestException.class, () -> wire.parseRequest(node));
    }

    @Test
    void formatsNonStreamResponse() {
        ObjectNode out = wire.formatResponse(new CanonicalChatResponse(
                "chatcmpl-1", "gpt-4o-mini", "hello", "stop", new TokenUsage(10, 2)));

        assertEquals("chat.completion", out.path("object").asText());
        assertEquals("hello", out.path("choices").get(0).path("message").path("content").asText());
        assertEquals("stop", out.path("choices").get(0).path("finish_reason").asText());
        assertEquals(12, out.path("usage").path("total_tokens").asInt());
    }

    @Test
    void parsesStopAsArray() throws Exception {
        JsonNode node = mapper.readTree(
                "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}],"
                        + "\"stop\":[\"END\",\"STOP\"]}");

        CanonicalChatRequest request = wire.parseRequest(node);

        assertEquals(List.of("END", "STOP"), request.stop());
    }
}
