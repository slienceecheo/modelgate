package com.modelgate.adapters.ollama;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class OllamaAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OllamaAdapter adapter = new OllamaAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("o-1", "svc", "http://127.0.0.1:11434", "llama3.1", 1, true, Map.of());
    }

    @Test
    void typeIsOllama() {
        assertEquals("ollama", adapter.type());
    }

    @Test
    void encodeBuildsTheOllamaChatBody() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("llama3.1",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, 0.6, 0.95, 128, List.of("STOP"));

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:11434/api/chat", up.url());
        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("llama3.1", body.path("model").asText());
        assertEquals("hi", body.path("messages").get(0).path("content").asText());
        assertEquals(0.6, body.path("options").path("temperature").asDouble());
        assertEquals(0.95, body.path("options").path("top_p").asDouble());
        assertEquals(128, body.path("options").path("num_predict").asInt());
        assertEquals("STOP", body.path("stop").get(0).asText());
        assertFalse(body.path("stream").asBoolean());
    }

    @Test
    void decodeReadsTheMessageAndUsage() {
        String jsonBody = "{\"model\":\"llama3.1\",\"message\":{\"role\":\"assistant\",\"content\":\"Hello\"},"
                + "\"done\":true,\"prompt_eval_count\":9,\"eval_count\":3}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("Hello", response.content());
        assertEquals("stop", response.finishReason());
        assertEquals(new TokenUsage(9, 3), response.usage());
    }

    @Test
    void decodeStreamReadsNdjsonAndStopsAtDoneTrue() {
        List<String> payloads = List.of(
                "{\"model\":\"llama3.1\",\"message\":{\"role\":\"assistant\",\"content\":\"Hi\"},\"done\":false}",
                "",
                "not-json",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\" there\"},\"done\":false}",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\"\"},\"done\":false}",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\"\"},\"done\":true,"
                        + "\"prompt_eval_count\":6,\"eval_count\":2}",
                "{\"model\":\"llama3.1\",\"message\":{\"content\":\"SHOULD-NOT-APPEAR\"},\"done\":false}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> {
                    assertEquals("assistant", c.role());
                    assertEquals("Hi", c.delta());
                })
                .assertNext(c -> assertEquals(" there", c.delta()))
                .assertNext(c -> {
                    assertEquals("stop", c.finishReason());
                    assertEquals(new TokenUsage(6, 2), c.usage());
                })
                .verifyComplete();
    }
}
