package com.modelgate.adapters.anthropic;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AnthropicAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final AnthropicAdapter adapter = new AnthropicAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("claude-1", "svc", "http://127.0.0.1:9999", "claude-3-5-sonnet", 1, true,
                Map.of("x-api-key", "sk-ant-test"));
    }

    @Test
    void typeIsAnthropic() {
        assertEquals("anthropic", adapter.type());
    }

    @Test
    void encodeMovesSystemMessagesToTheTopLevel() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("claude-3-5-sonnet",
                List.of(new CanonicalChatRequest.Message("system", "be terse"),
                        new CanonicalChatRequest.Message("user", "hi")),
                false, false, 0.3, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:9999/v1/messages", up.url());
        assertEquals("sk-ant-test", up.headers().get("x-api-key"));
        assertEquals("2023-06-01", up.headers().get("anthropic-version"));

        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("claude-3-5-sonnet", body.path("model").asText());
        assertEquals("be terse", body.path("system").asText());
        assertEquals(1, body.path("messages").size(), "the system message must not be in messages");
        assertEquals("user", body.path("messages").get(0).path("role").asText());
        assertEquals(1024, body.path("max_tokens").asInt(), "max_tokens is required by Anthropic");
        assertEquals(0.3, body.path("temperature").asDouble());
    }

    @Test
    void encodeUsesStopSequencesAndTheRequestedMaxTokens() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, true, null, 0.9, 256, List.of("STOP"));

        JsonNode body = mapper.readTree(adapter.encode(request, instance()).jsonBody());

        assertEquals(256, body.path("max_tokens").asInt());
        assertEquals(0.9, body.path("top_p").asDouble());
        assertTrue(body.path("stream").asBoolean());
        assertEquals("STOP", body.path("stop_sequences").get(0).asText());
    }

    @Test
    void decodeJoinsAllTextBlocks() {
        String jsonBody = "{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\","
                + "\"content\":[{\"type\":\"text\",\"text\":\"Hello\"},{\"type\":\"text\",\"text\":\", world\"}],"
                + "\"stop_reason\":\"end_turn\",\"usage\":{\"input_tokens\":10,\"output_tokens\":4}}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("Hello, world", response.content());
        assertEquals("end_turn", response.finishReason());
        assertEquals(new TokenUsage(10, 4), response.usage());
        assertEquals("msg_1", response.id());
    }

    @Test
    void decodeStreamMapsTheAnthropicEventsAndStopsAtMessageStop() {
        List<String> payloads = List.of(
                "{\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-3-5-sonnet\","
                        + "\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}",
                "{\"type\":\"ping\"}",
                "not-json",
                "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hi\"}}",
                "{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\" there\"}}",
                "{\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},"
                        + "\"usage\":{\"output_tokens\":2}}",
                "{\"type\":\"message_stop\"}",
                "{\"type\":\"content_block_delta\",\"delta\":{\"text\":\"SHOULD-NOT-APPEAR\"}}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("assistant", c.role()))
                .assertNext(c -> assertEquals("Hi", c.delta()))
                .assertNext(c -> assertEquals(" there", c.delta()))
                .assertNext(c -> {
                    assertEquals("end_turn", c.finishReason());
                    assertEquals(new TokenUsage(10, 2), c.usage());
                })
                .verifyComplete();
    }

    @Test
    void decodeStreamSkipsEmptyPayloadsInsteadOfEnding() {
        List<String> payloads = List.of("", "   ",
                "{\"type\":\"content_block_delta\",\"delta\":{\"text\":\"x\"}}",
                "{\"type\":\"message_stop\"}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("x", c.delta()))
                .verifyComplete();
    }
}
