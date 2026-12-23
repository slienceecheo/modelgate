package com.modelgate.access;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

/**
 * Writes bodies straight to the response. Streaming has to write incrementally, which rules out a
 * {@code Mono<ResponseEntity<?>>} return value whose type is fixed before the first byte is produced.
 */
@Component
public class ResponseWriter {

    private static final MediaType EVENT_STREAM = MediaType.parseMediaType("text/event-stream;charset=UTF-8");

    private final ObjectMapper mapper;

    public ResponseWriter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public Mono<Void> json(ServerHttpResponse response, int status, JsonNode body) {
        response.setStatusCode(HttpStatus.valueOf(status));
        response.getHeaders().setContentType(MediaType.APPLICATION_JSON);
        byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        return response.writeWith(Mono.just(buffer));
    }

    public Mono<Void> sse(ServerHttpResponse response, Flux<String> frames) {
        response.setStatusCode(HttpStatus.OK);
        response.getHeaders().setContentType(EVENT_STREAM);
        response.getHeaders().setCacheControl("no-cache");
        response.getHeaders().set("X-Accel-Buffering", "no");
        return response.writeAndFlushWith(
                frames.map(frame -> Mono.just(response.bufferFactory()
                        .wrap(frame.getBytes(StandardCharsets.UTF_8)))));
    }

    public Mono<Void> error(ServerHttpResponse response, int status, String type, String code, String message) {
        return json(response, status, ErrorBody.of(mapper, type, code, message));
    }
}
