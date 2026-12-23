package com.modelgate.adapters.openai;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.CanonicalChatRequest;
import com.modelgate.spi.CanonicalChatResponse;
import com.modelgate.spi.InstanceView;
import com.modelgate.spi.TokenUsage;
import com.modelgate.spi.UpstreamRequest;
import com.modelgate.spi.UpstreamResponse;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OpenAiAdapterTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiAdapter adapter = new OpenAiAdapter(mapper);

    private static InstanceView instance() {
        return new InstanceView("stub-1", "stub", "http://127.0.0.1:9999/", "gpt-4o-mini", 1, true,
                Map.of("Authorization", "Bearer sk-test"));
    }

    @Test
    void typeIsOpenai() {
        assertEquals("openai", adapter.type());
    }

    @Test
    void encodeBuildsUpstreamRequest() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, true, 0.7, null, 256, List.of("\n"));

        UpstreamRequest up = adapter.encode(request, instance());

        assertEquals("http://127.0.0.1:9999/v1/chat/completions", up.url());
        assertEquals("Bearer sk-test", up.headers().get("Authorization"));
        assertEquals("application/json", up.headers().get("Content-Type"));

        JsonNode body = mapper.readTree(up.jsonBody());
        assertEquals("gpt-4o-mini", body.path("model").asText());
        assertEquals("user", body.path("messages").get(0).path("role").asText());
        assertEquals("hi", body.path("messages").get(0).path("content").asText());
        assertTrue(body.path("stream").asBoolean());
        assertTrue(body.path("stream_options").path("include_usage").asBoolean());
        assertEquals(0.7, body.path("temperature").asDouble());
        assertEquals(256, body.path("max_tokens").asInt());
        assertEquals("\n", body.path("stop").get(0).asText());
        assertFalse(body.has("top_p"));
    }

    @Test
    void encodeOmitsStreamOptionsWhenNotRequested() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, false, null, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        JsonNode body = mapper.readTree(up.jsonBody());
        assertFalse(body.path("stream").asBoolean());
        assertFalse(body.has("stream_options"));
    }

    @Test
    void encodeOmitsStreamOptionsWhenStreamingWithoutUsageRequested() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                true, false, null, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        JsonNode body = mapper.readTree(up.jsonBody());
        assertTrue(body.path("stream").asBoolean());
        assertFalse(body.has("stream_options"));
    }

    @Test
    void encodeOmitsStreamOptionsWhenUsageRequestedButNotStreaming() throws Exception {
        CanonicalChatRequest request = new CanonicalChatRequest("gpt-4o-mini",
                List.of(new CanonicalChatRequest.Message("user", "hi")),
                false, true, null, null, null, null);

        UpstreamRequest up = adapter.encode(request, instance());

        JsonNode body = mapper.readTree(up.jsonBody());
        assertFalse(body.path("stream").asBoolean());
        assertFalse(body.has("stream_options"));
    }

    @Test
    void decodeParsesNonStreamResponse() {
        String jsonBody = "{\"id\":\"chatcmpl-1\",\"object\":\"chat.completion\",\"model\":\"gpt-4o-mini\","
                + "\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"hello\"},"
                + "\"finish_reason\":\"stop\"}],"
                + "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2,\"total_tokens\":12}}";

        CanonicalChatResponse response = adapter.decode(new UpstreamResponse(200, jsonBody));

        assertEquals("hello", response.content());
        assertEquals("stop", response.finishReason());
        assertEquals(new TokenUsage(10, 2), response.usage());
        assertEquals("chatcmpl-1", response.id());
    }

    @Test
    void decodeStreamParsesSsePayloadsAndStopsAtDone() {
        List<String> payloads = List.of(
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{\"role\":\"assistant\",\"content\":\"\"},\"finish_reason\":null}]}",
                "not-json",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{\"content\":\"你\"},\"finish_reason\":null}]}",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{\"content\":\"好\"},\"finish_reason\":null}]}",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{},\"finish_reason\":\"stop\"}]}",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[],"
                        + "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2}}",
                "[DONE]",
                "{\"id\":\"c1\",\"model\":\"gpt-4o-mini\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{\"content\":\"SHOULD-NOT-APPEAR\"},\"finish_reason\":null}]}");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("assistant", c.role()))
                .assertNext(c -> assertEquals("你", c.delta()))
                .assertNext(c -> assertEquals("好", c.delta()))
                .assertNext(c -> assertEquals("stop", c.finishReason()))
                .assertNext(c -> assertEquals(new TokenUsage(10, 2), c.usage()))
                .verifyComplete();
    }

    @Test
    void decodeStreamSkipsEmptyPayloadsInsteadOfEndingTheStream() {
        List<String> payloads = List.of(
                "{\"id\":\"c1\",\"model\":\"m\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{\"content\":\"a\"},\"finish_reason\":null}]}",
                "",
                "   ",
                "{\"id\":\"c1\",\"model\":\"m\",\"choices\":[{\"index\":0,"
                        + "\"delta\":{\"content\":\"b\"},\"finish_reason\":null}]}",
                "[DONE]");

        StepVerifier.create(adapter.decodeStream(Flux.fromIterable(payloads)))
                .assertNext(c -> assertEquals("a", c.delta()))
                .assertNext(c -> assertEquals("b", c.delta()))
                .verifyComplete();
    }
}
