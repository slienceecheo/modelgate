package com.modelgate.adapters.gemini;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.*;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class GeminiAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final GeminiAdapter adapter = new GeminiAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("g-1", "svc", "http://127.0.0.1:9999/", "gemini-1.5-flash", 1, true,
                Map.of("x-goog-api-key", "AIza-test"));
    }

    @Test
    void typeIsGemini() {
        assertEquals("gemini", adapter.type());
    }

    @Test
    void encodeNonStreamUsesGenerateContent() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gemini-1.5-flash",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, 0.5, null, 100, null);

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:9999/v1beta/models/gemini-1.5-flash:generateContent", up.url());
        assertEquals("AIza-test", up.headers().get("x-goog-api-key"));

        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("hi", body.path("contents").get(0).path("parts").get(0).path("text").asText());
        assertEquals("user", body.path("contents").get(0).path("role").asText());
        assertEquals(0.5, body.path("generationConfig").path("temperature").asDouble());
        assertEquals(100, body.path("generationConfig").path("maxOutputTokens").asInt());
    }

    @Test
    void encodeStreamUsesAltSse() {
        CanonicalChatRequest request = new CanonicalChatRequest("gemini-1.5-flash",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, false, null, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        assertTrue(up.url().contains(":streamGenerateContent"));
        assertTrue(up.url().contains("alt=sse"));
    }

    @Test
    void encodeMapsTheSystemMessageToSystemInstruction() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("m",
                List.of(new CanonicalChatRequest.Message("system", "be brief"),
                        new CanonicalChatRequest.Message("assistant", "ok"),
                        new CanonicalChatRequest.Message("user", "hi")),
                false, false, null, null, null, null);

        JsonNode body = mapper.readTree(adapter.encode(request, instance()).jsonBody());

        assertEquals("be brief",
                body.path("systemInstruction").path("parts").get(0).path("text").asText());
        assertEquals(2, body.path("contents").size());
        assertEquals("model", body.path("contents").get(0).path("role").asText(),
                "assistant maps to Gemini's 'model' role");
    }

    @Test
    void decodeReadsCandidatesAndUsage() {
        String jsonBody = "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hello\"},{\"text\":\" there\"}]},"
                + "\"finishReason\":\"STOP\"}],"
                + "\"usageMetadata\":{\"promptTokenCount\":7,\"candidatesTokenCount\":3}}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("Hello there", response.content());
        assertEquals("STOP", response.finishReason());
        assertEquals(new TokenUsage(7, 3), response.usage());
    }

    @Test
    void decodeStreamSkipsJsonArrayPunctuationAndAccumulatesText() {
        List<String> payloads = List.of(
                "[",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Hi\"}]}}]}",
                ",",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\" there\"}]},\"finishReason\":\"STOP\"}],"
                        + "\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":2}}",
                "]");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("Hi", c.delta()))
                .assertNext(c -> {
                    assertEquals(" there", c.delta());
                    assertEquals("STOP", c.finishReason());
                    assertEquals(new TokenUsage(5, 2), c.usage());
                })
                .verifyComplete();
    }

    @Test
    void decodeStreamSkipsGarbageWithoutEnding() {
        List<String> payloads = List.of("not-json",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"ok\"}]}}]}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("ok", c.delta()))
                .verifyComplete();
    }

    @Test
    void everyChunkOfOneStreamCarriesTheSameSynthesisedId() {
        List<String> payloads = List.of(
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"a\"}]}}]}",
                "{\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"b\"}]}}]}");

        List<CanonicalStreamChunk> chunks =
                adapter.decodeStream(Flux.fromIterable(payloads)).collectList().block();

        assertNotNull(chunks);
        assertEquals(2, chunks.size());
        assertFalse(chunks.get(0).id().isBlank(), "Gemini sends no id, so the adapter must synthesise one");
        assertEquals(chunks.get(0).id(), chunks.get(1).id(),
                "one response must not look like several");
    }
}
