package com.modelgate.pipeline;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.spi.CanonicalStreamChunk;
import com.modelgate.spi.TokenUsage;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OpenAiSseBridgeTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final OpenAiSseBridge bridge = new OpenAiSseBridge(mapper);

    private static String payload(String frame) {
        return frame.substring("data: ".length()).trim();
    }

    @Test
    void formatsChunksAsSseFramesAndAppendsDone() throws Exception {
        Flux<CanonicalStreamChunk> chunks = Flux.just(
                new CanonicalStreamChunk("c1", "gpt-4o-mini", "assistant", "", null, null),
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, "你", null, null),
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, "", "stop", null),
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, null, null, new TokenUsage(10, 2)));

        List<String> frames = new ArrayList<>(bridge.toFrames(chunks).collectList().block());

        assertEquals(5, frames.size());
        for (int i = 0; i < 4; i++) {
            assertTrue(frames.get(i).startsWith("data: "));
            assertTrue(frames.get(i).endsWith("\n\n"));
        }
        assertEquals("data: [DONE]\n\n", frames.get(4));

        JsonNode first = mapper.readTree(payload(frames.get(0)));
        assertEquals("chat.completion.chunk", first.path("object").asText());
        assertEquals("assistant", first.path("choices").get(0).path("delta").path("role").asText());

        assertEquals("你", mapper.readTree(payload(frames.get(1)))
                .path("choices").get(0).path("delta").path("content").asText());
        assertEquals("stop", mapper.readTree(payload(frames.get(2)))
                .path("choices").get(0).path("finish_reason").asText());
        assertEquals(10, mapper.readTree(payload(frames.get(3))).path("usage").path("prompt_tokens").asInt());
        assertEquals(12, mapper.readTree(payload(frames.get(3))).path("usage").path("total_tokens").asInt());
        assertTrue(mapper.readTree(payload(frames.get(3))).path("choices").isEmpty());
    }

    @Test
    void appendsDoneEvenWhenUpstreamCompletesWithoutFinishReason() {
        Flux<CanonicalStreamChunk> chunks = Flux.just(
                new CanonicalStreamChunk("c1", "gpt-4o-mini", null, "hi", null, null));

        List<String> frames = bridge.toFrames(chunks).collectList().block();

        assertEquals("data: [DONE]\n\n", frames.get(frames.size() - 1));
    }

    @Test
    void propagatesCancellationToUpstreamFlux() {
        AtomicBoolean cancelled = new AtomicBoolean();
        Flux<CanonicalStreamChunk> upstream = Flux.<CanonicalStreamChunk>never()
                .doOnCancel(() -> cancelled.set(true));

        StepVerifier.create(bridge.toFrames(upstream), 0).thenCancel().verify();

        assertTrue(cancelled.get());
    }

    @Test
    void rendersBothChoiceAndUsageWhenAChunkCarriesBoth() throws Exception {
        TokenUsage usage = new TokenUsage(10, 2);
        Flux<CanonicalStreamChunk> chunks = Flux.just(
                new CanonicalStreamChunk("c1", "m", null, "tail", "stop", usage));

        List<String> frames = bridge.toFrames(chunks).collectList().block();

        JsonNode first = mapper.readTree(payload(frames.get(0)));
        assertEquals("stop", first.path("choices").get(0).path("finish_reason").asText());
        assertEquals("tail", first.path("choices").get(0).path("delta").path("content").asText());
        assertEquals(12, first.path("usage").path("total_tokens").asInt());
    }

    @Test
    void everyFrameOfOneStreamSharesTheSameCreatedTimestamp() throws Exception {
        Flux<CanonicalStreamChunk> chunks = Flux.just(
                new CanonicalStreamChunk("c1", "m", "assistant", "", null, null),
                new CanonicalStreamChunk("c1", "m", null, "hi", null, null));

        List<String> frames = bridge.toFrames(chunks).collectList().block();

        long first = mapper.readTree(payload(frames.get(0))).path("created").asLong();
        long second = mapper.readTree(payload(frames.get(1))).path("created").asLong();
        assertEquals(first, second);
    }
}
