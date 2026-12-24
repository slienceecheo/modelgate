package com.modelgate.pipeline;

/**
 * The upstream accepted the request but went quiet for longer than the configured budget.
 *
 * <p>Two phases, two durations: {@code firstTokenTimeoutMs} covers the wait for the first streamed chunk
 * (a request that never starts talking), {@code idleTimeoutMs} covers the gap between chunks once the stream
 * is under way (a stream that stops talking). The non-streaming path has its own whole-response timeout on
 * the HTTP client.
 *
 * <p>It is an {@link UpstreamException} on purpose. The breaker should count an upstream that goes silent
 * the same way it counts one that returns 502 — the upstream is at fault, not the caller — and the error
 * handler classifies anything that is not an upstream fault as a rejection. Extending it keeps a timeout in
 * the "failure" bucket where it belongs.
 */
public class UpstreamTimeoutException extends UpstreamException {

    /** Which budget was exceeded, so the log and the metric can say. */
    public enum Phase {
        FIRST_TOKEN,
        IDLE
    }

    private final Phase phase;
    private final long budgetMs;

    public UpstreamTimeoutException(Phase phase, long budgetMs) {
        super(504, "upstream " + (phase == Phase.FIRST_TOKEN ? "did not send a first token" : "went idle")
                + " within " + budgetMs + " ms", null);
        this.phase = phase;
        this.budgetMs = budgetMs;
    }

    public Phase phase() {
        return phase;
    }

    public long budgetMs() {
        return budgetMs;
    }
}
