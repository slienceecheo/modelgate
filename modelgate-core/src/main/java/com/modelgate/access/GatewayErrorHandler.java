package com.modelgate.access;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.pipeline.UpstreamException;
import com.modelgate.route.ModelNotFoundException;
import com.modelgate.route.NoAvailableInstanceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.reactive.error.ErrorWebExceptionHandler;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

/**
 * The single place a failure becomes a response. Registered ahead of Boot's default handler so the OpenAI error
 * envelope wins even for failures raised inside the reactive pipeline.
 */
@Component
@Order(-2)
public class GatewayErrorHandler implements ErrorWebExceptionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(GatewayErrorHandler.class);

    private final ObjectMapper mapper;

    public GatewayErrorHandler(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable throwable) {
        Mapping mapping = map(throwable);

        if (mapping.status() >= 500) {
            LOG.warn("request failed: {} {}", mapping.code(), throwable.toString());
        }

        byte[] body = ErrorBody.of(mapper, mapping.type(), mapping.code(), throwable.getMessage())
                .toString().getBytes(StandardCharsets.UTF_8);
        exchange.getResponse().setStatusCode(HttpStatus.valueOf(mapping.status()));
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(body);
        return exchange.getResponse().writeWith(Mono.just(buffer));
    }

    private static Mapping map(Throwable throwable) {
        if (throwable instanceof InvalidRequestException) {
            return new Mapping(400, "invalid_request_error", "invalid_request");
        }
        if (throwable instanceof ModelNotFoundException) {
            return new Mapping(404, "invalid_request_error", "model_not_found");
        }
        if (throwable instanceof NoAvailableInstanceException) {
            return new Mapping(503, "server_error", "no_available_instance");
        }
        if (throwable instanceof UpstreamException) {
            return new Mapping(502, "server_error", "upstream_error");
        }
        return new Mapping(500, "server_error", "internal_error");
    }

    private record Mapping(int status, String type, String code) {
    }
}
