package com.modelgate.spi;

import reactor.core.publisher.Flux;

/**
 * One upstream protocol. The core never references a concrete protocol; adding a protocol means adding an
 * implementation and putting it on the classpath.
 */
public interface ProtocolAdapter {

    /** Protocol identifier, matching {@code ServiceDef.adapterType()} in the configuration. */
    String type();

    /** Encode a canonical request into the wire request this upstream expects. */
    UpstreamRequest encode(CanonicalChatRequest request, InstanceView instance);

    /** Decode a complete (non-streaming) upstream body. */
    CanonicalChatResponse decode(UpstreamResponse response);

    /**
     * Decode an upstream stream. The inbound publisher carries the payload of each server-sent event with the
     * {@code data:} prefix already removed by WebFlux, or one NDJSON line per element. An element equal to
     * {@code [DONE]} terminates the stream; elements that cannot be parsed are dropped.
     */
    Flux<CanonicalStreamChunk> decodeStream(Flux<String> upstreamPayloads);
}
