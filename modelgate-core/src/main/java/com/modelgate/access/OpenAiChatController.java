package com.modelgate.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.pipeline.ChatPipeline;
import com.modelgate.pipeline.OpenAiSseBridge;
import com.modelgate.spi.CanonicalChatRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

/**
 * The OpenAI-compatible entry point. Requests and responses both use the OpenAI shape, so any OpenAI SDK
 * pointed at this host works unchanged.
 */
@RestController
public class OpenAiChatController {

    private final ObjectMapper mapper;
    private final OpenAiWire wire;
    private final ChatPipeline pipeline;
    private final OpenAiSseBridge bridge;
    private final ResponseWriter writer;

    public OpenAiChatController(ObjectMapper mapper, OpenAiWire wire, ChatPipeline pipeline,
            OpenAiSseBridge bridge, ResponseWriter writer) {
        this.mapper = mapper;
        this.wire = wire;
        this.pipeline = pipeline;
        this.bridge = bridge;
        this.writer = writer;
    }

    @PostMapping("/v1/chat/completions")
    public Mono<Void> chat(@RequestBody Mono<JsonNode> body, ServerHttpResponse response) {
        return body.defaultIfEmpty(mapper.createObjectNode())
                .flatMap(node -> {
                    CanonicalChatRequest request = wire.parseRequest(node);
                    if (!request.stream()) {
                        return pipeline.complete(request)
                                .map(wire::formatResponse)
                                .flatMap(payload -> writer.json(response, 200, payload));
                    }
                    return writer.sse(response, bridge.toFrames(pipeline.streamChunks(request)));
                });
    }
}
