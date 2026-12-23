package com.modelgate.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.modelgate.pipeline.ChatPipeline;
import com.modelgate.pipeline.OpenAiSseBridge;
import com.modelgate.spi.CanonicalChatRequest;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

/**
 * The OpenAI-compatible entry point. Requests and responses both use the OpenAI shape, so any OpenAI SDK
 * pointed at this host works unchanged.
 *
 * <p>{@code X-Affinity-Key} is passed through to instance selection so a caller that needs its requests to
 * land on the same upstream (a warm cache, a stateful session) can ask for it.
 */
@RestController
public class OpenAiChatController {

    private final OpenAiWire wire;
    private final ChatPipeline pipeline;
    private final OpenAiSseBridge bridge;
    private final ResponseWriter writer;

    public OpenAiChatController(OpenAiWire wire, ChatPipeline pipeline,
            OpenAiSseBridge bridge, ResponseWriter writer) {
        this.wire = wire;
        this.pipeline = pipeline;
        this.bridge = bridge;
        this.writer = writer;
    }

    @PostMapping("/v1/chat/completions")
    public Mono<Void> chat(@RequestBody Mono<JsonNode> body, ServerWebExchange exchange,
            ServerHttpResponse response) {
        String affinityKey = exchange.getRequest().getHeaders().getFirst(ChatPipeline.AFFINITY_HEADER);
        String apiKeyId = ApiKeyIdentity.of(
                exchange.getRequest().getHeaders().getFirst(ChatPipeline.API_KEY_HEADER));
        Object requestIdAttribute = exchange.getAttributes().get(RequestIdWebFilter.ATTRIBUTE);
        String requestId = requestIdAttribute == null ? null : requestIdAttribute.toString();
        return body.flatMap(node -> {
            CanonicalChatRequest request = wire.parseRequest(node);
            if (!request.stream()) {
                return pipeline.complete(request, affinityKey, apiKeyId, requestId)
                        .map(wire::formatResponse)
                        .flatMap(payload -> writer.json(response, 200, payload));
            }
            return writer.sse(response,
                    bridge.toFrames(pipeline.streamChunks(request, affinityKey, apiKeyId, requestId)));
        });
    }
}
