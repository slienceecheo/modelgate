package com.modelgate.access;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.observe.MetricsRecorder;
import com.modelgate.pipeline.RateLimitExceededException;
import com.modelgate.pipeline.UpstreamException;
import com.modelgate.pipeline.UpstreamTimeoutException;
import com.modelgate.route.ModelNotFoundException;
import com.modelgate.route.NoAvailableInstanceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.web.reactive.error.ErrorWebExceptionHandler;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;

/**
 * The single place a failure becomes a response. Registered ahead of Boot's default handler so the OpenAI error
 * envelope wins even for failures raised inside the reactive pipeline.
 *
 * <p>Two rules keep this trustworthy. A framework exception arrives carrying its own status, and that status is
 * the answer — a malformed body is the caller's 400, an unknown path is a 404, not a gateway fault. And a 5xx
 * never echoes the exception message, because those messages carry upstream hostnames and configuration detail
 * that belong in the log, not in a client's response.
 */
@Component
@Order(-2)
public class GatewayErrorHandler implements ErrorWebExceptionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(GatewayErrorHandler.class);

    private final ObjectMapper mapper;
    private final MetricsRecorder metrics;

    public GatewayErrorHandler(ObjectMapper mapper, MetricsRecorder metrics) {
        this.mapper = mapper;
        this.metrics = metrics;
    }

    @Override
    public Mono<Void> handle(ServerWebExchange exchange, Throwable throwable) {
        Mapping mapping = map(throwable);

        if (mapping.status() >= 500) {
            LOG.warn("request failed: {}", mapping.code(), throwable);
        } else {
            LOG.debug("request rejected: {} {}", mapping.code(), throwable.toString());
        }

        if (exchange.getResponse().isCommitted()) {
            LOG.warn("response already committed, closing without an error body: {}", mapping.code());
            return Mono.empty();
        }

        if (exchange.getResponse().isCommitted()) {
            LOG.warn("response already committed, closing without an error body: {}", mapping.code());
            return Mono.empty();
        }

        // A failure that never reached an upstream is still a request the gateway served, and leaving it out of
        // the totals makes the overview report a healthier error rate than reality. Only failures that provably
        // happen *before* the pipeline records its own timer are counted here: the pipeline writes a failure
        // timer in its `doFinally`, so recording an upstream 502 here too would count that request twice.
        if (neverReachedThePipeline(throwable)) {
            metrics.recordRequest("", "", "", false, MetricsRecorder.Outcome.REJECTED,
                    since(exchange.getAttributes().get(RequestIdWebFilter.START_NANOS_ATTRIBUTE)));
        }

        // The exception carries the instance whose rule refused, not the service, and the request never arrived
        // there; naming an instance it did not visit would misattribute the rejection on a dashboard.
        boolean rateLimitedRefusal = throwable instanceof RateLimitExceededException;
        if (rateLimitedRefusal) {
            RateLimitExceededException rateLimited = (RateLimitExceededException) throwable;
            long retrySeconds = Math.max(1,
                    (long) Math.ceil(rateLimited.retryAfter().toMillis() / 1000.0));
            exchange.getResponse().getHeaders().set("Retry-After", String.valueOf(retrySeconds));
            if (rateLimited.limit() > 0) {
                exchange.getResponse().getHeaders().set("X-RateLimit-Limit-Requests",
                        String.valueOf(rateLimited.limit()));
                exchange.getResponse().getHeaders().set("X-RateLimit-Remaining-Requests", "0");
                exchange.getResponse().getHeaders().set("X-RateLimit-Reset-Requests",
                        retrySeconds + "s");
            }
        }

        String message = mapping.status() >= 500 ? mapping.publicMessage() : throwable.getMessage();
        if (rateLimitedRefusal) {
            // Do not echo the exception message: it names the instance, which is internal topology.
            message = "rate limit exceeded";
        }
        byte[] body = ErrorBody.of(mapper, mapping.type(), mapping.code(), message)
                .toString().getBytes(StandardCharsets.UTF_8);
        exchange.getResponse().setStatusCode(HttpStatus.valueOf(mapping.status()));
        exchange.getResponse().getHeaders().setContentType(MediaType.APPLICATION_JSON);
        DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(body);
        return exchange.getResponse().writeWith(Mono.just(buffer));
    }

    /**
     * True for failures that happen before the pipeline can write its own request timer.
     *
     * <p>That means everything except an upstream fault: a body that will not parse, an unknown model, a
     * request with no instance to go to, a rate-limit refusal, or an exception from the routing and encoding
     * steps. An {@link UpstreamException} is excluded on purpose — the pipeline's {@code doFinally} has already
     * timed that request, and timing it again here would count it twice.
     */
    private static boolean neverReachedThePipeline(Throwable throwable) {
        return !(throwable instanceof UpstreamException);
    }

    /** Nanoseconds elapsed since the filter recorded the request start; zero when the attribute is absent. */
    private static long since(Object startNanos) {
        if (startNanos instanceof Long start) {
            return Math.max(0, System.nanoTime() - start);
        }
        return 0L;
    }

    private static Mapping map(Throwable throwable) {
        if (throwable instanceof InvalidRequestException) {
            return new Mapping(400, "invalid_request_error", "invalid_request", null);
        }
        if (throwable instanceof ModelNotFoundException) {
            return new Mapping(404, "invalid_request_error", "model_not_found", null);
        }
        if (throwable instanceof NoAvailableInstanceException) {
            return new Mapping(503, "server_error", "no_available_instance", "no available instance");
        }
        if (throwable instanceof UpstreamTimeoutException timeout) {
            return new Mapping(504, "server_error",
                    timeout.phase() == UpstreamTimeoutException.Phase.FIRST_TOKEN
                            ? "upstream_timeout" : "upstream_idle_timeout",
                    "upstream timed out");
        }
        if (throwable instanceof UpstreamException) {
            return new Mapping(502, "server_error", "upstream_error", "upstream request failed");
        }
        if (throwable instanceof RateLimitExceededException) {
            return new Mapping(429, "rate_limit_error", "rate_limited", "rate limit exceeded");
        }
        if (throwable instanceof ResponseStatusException statusException) {
            return fromStatus(statusException.getStatusCode());
        }
        return new Mapping(500, "server_error", "internal_error", "internal error");
    }

    /** Framework exceptions already know their status; map it onto an OpenAI code without inventing a 500. */
    private static Mapping fromStatus(HttpStatusCode status) {
        int code = status.value();
        return switch (code) {
            case 400, 422 -> new Mapping(400, "invalid_request_error", "invalid_request", null);
            case 404 -> new Mapping(404, "invalid_request_error", "not_found", null);
            case 405 -> new Mapping(405, "invalid_request_error", "method_not_allowed", null);
            case 406 -> new Mapping(406, "invalid_request_error", "not_acceptable", null);
            case 413 -> new Mapping(413, "invalid_request_error", "payload_too_large", null);
            case 415 -> new Mapping(415, "invalid_request_error", "unsupported_media_type", null);
            default -> code >= 500
                    ? new Mapping(code, "server_error", "internal_error", "internal error")
                    : new Mapping(code, "invalid_request_error", "invalid_request", null);
        };
    }

    private record Mapping(int status, String type, String code, String publicMessage) {
    }
}
