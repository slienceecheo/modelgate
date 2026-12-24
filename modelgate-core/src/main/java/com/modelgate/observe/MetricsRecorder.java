package com.modelgate.observe;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * The gateway's meters.
 *
 * <p>Every method swallows its own failures. Observability is a side channel: a broken meter registry must cost
 * a metric, never a request. The catch blocks log at debug because a metrics backend outage would otherwise
 * fill the log with the same stack trace on every call.
 *
 * <p>Tag values are never null — Micrometer rejects null — and "not applicable" is spelled as the empty string
 * rather than {@code "unknown"}, which could collide with an instance actually named unknown.
 */
@Component
public class MetricsRecorder {

    private static final Logger LOG = LoggerFactory.getLogger(MetricsRecorder.class);

    /** What happened to a request. Four values, because success/failure alone cannot tell a rejection from a loss. */
    public enum Outcome {
        SUCCESS("success"), FAILURE("failure"), REJECTED("rejected"), CANCELLED("cancelled");

        private final String tag;

        Outcome(String tag) {
            this.tag = tag;
        }

        public String tag() {
            return tag;
        }
    }

    private final MeterRegistry registry;

    public MetricsRecorder(MeterRegistry registry) {
        this.registry = registry;
    }

    /**
     * Record one request three ways, because the three answers need three shapes.
     *
     * <p>{@code gateway.request.duration} carries the full tag set for per-instance drilldown. A percentile
     * cannot be summed from those timers, though: one slow failure timer among many fast success timers makes
     * the median-of-per-timers jump, so {@code gateway.request.latency} is the untagged roll-up whose own
     * percentiles <em>are</em> the gateway-wide ones. {@code gateway.requests} counts outcomes, so a total never
     * depends on which tag combinations happen to exist.
     */
    public void recordRequest(String service, String instance, String adapter, boolean stream,
            Outcome outcome, long durationNanos) {
        try {
            String outcomeTag = outcome == null ? Outcome.FAILURE.tag() : outcome.tag();
            long clamped = Math.max(0, durationNanos);

            Timer.builder("gateway.request.duration")
                    .description("Request duration at the gateway")
                    .tag("service", orEmpty(service))
                    .tag("instance", orEmpty(instance))
                    .tag("adapter", orEmpty(adapter))
                    .tag("stream", String.valueOf(stream))
                    .tag("outcome", outcomeTag)
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .register(registry)
                    .record(clamped, TimeUnit.NANOSECONDS);

            Timer.builder("gateway.request.latency")
                    .description("Every request, no tags: its percentiles are the gateway-wide percentiles")
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .register(registry)
                    .record(clamped, TimeUnit.NANOSECONDS);

            Counter.builder("gateway.requests")
                    .description("Requests by outcome")
                    .tag("outcome", outcomeTag)
                    .register(registry)
                    .increment();
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    public void recordFirstToken(String model, long ttftNanos) {
        try {
            Timer.builder("gateway.ttft")
                    .description("Time to first token")
                    .tag("model", orEmpty(model))
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .register(registry)
                    .record(Math.max(0, ttftNanos), TimeUnit.NANOSECONDS);
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    public void recordTokens(String model, int promptTokens, int completionTokens) {
        try {
            if (promptTokens > 0) {
                Counter.builder("gateway.tokens")
                        .tag("model", orEmpty(model))
                        .tag("type", "prompt")
                        .register(registry)
                        .increment(promptTokens);
            }
            if (completionTokens > 0) {
                Counter.builder("gateway.tokens")
                        .tag("model", orEmpty(model))
                        .tag("type", "completion")
                        .register(registry)
                        .increment(completionTokens);
            }
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    public void recordRateLimited(String scope) {
        try {
            Counter.builder("gateway.ratelimit.rejected")
                    .tag("scope", orEmpty(scope))
                    .register(registry)
                    .increment();
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    public void recordRetry(String instance) {
        try {
            Counter.builder("gateway.request.retry")
                    .description("Attempts that failed and were retried")
                    .tag("instance", orEmpty(instance))
                    .register(registry)
                    .increment();
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    public void recordClientDisconnect() {
        try {
            Counter.builder("gateway.client.disconnect").register(registry).increment();
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    public void recordCallRecordDropped() {
        try {
            Counter.builder("gateway.call_record.dropped").register(registry).increment();
        } catch (RuntimeException e) {
            debug(e);
        }
    }

    /** How many call records have been dropped because the queue was full; used by tests and dashboards. */
    public long callRecordDroppedCount() {
        try {
            Counter counter = registry.find("gateway.call_record.dropped").counter();
            return counter == null ? 0 : (long) counter.count();
        } catch (RuntimeException e) {
            debug(e);
            return 0;
        }
    }

    private static String orEmpty(String value) {
        return value == null ? "" : value;
    }

    private static void debug(RuntimeException e) {
        LOG.debug("metrics recording failed: {}", e.toString());
    }
}
