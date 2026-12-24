package com.modelgate.pipeline;

/**
 * Which failures may be retried, and which may not.
 *
 * <p>This is the whole policy in one place because getting it wrong is worse than not retrying at all. The two
 * ways to get it wrong: retrying a request that was the caller's mistake (so the same bad request is sent
 * again), and retrying a request the caller already saw the beginning of (so the answer is duplicated or
 * contradicted).
 *
 * <p><b>Retryable</b>
 * <ul>
 *   <li>A transport failure (connection refused, DNS, reset) — nothing was delivered.</li>
 *   <li>A 5xx from the upstream — the upstream tried and failed; another instance may not.</li>
 *   <li>Our own first-token/idle timeout — the upstream went silent, which is the upstream's fault.</li>
 * </ul>
 *
 * <p><b>Not retryable</b>
 * <ul>
 *   <li>A 4xx — the caller's request is what is wrong; the same request will fail the same way.</li>
 *   <li>A 429 — retrying a quota refusal is how a rate limiter stops meaning anything.</li>
 *   <li>A decode failure — the upstream answered with something we cannot parse; a retry would most likely
 *       produce the same body, and if it did not, the caller would see two different answers.</li>
 *   <li>Anything that is not an upstream fault: a rate-limit refusal from our own chain, a model that does not
 *       exist, a cancel.</li>
 * </ul>
 *
 * <p>Retries are also bounded outside this class: at most {@code retryMaxAttempts} attempts, and never to an
 * instance already tried for this request.
 */
final class RetryPolicy {

    private RetryPolicy() {
    }

    static boolean isRetryable(Throwable error) {
        if (error instanceof UpstreamTimeoutException) {
            return true;
        }
        if (error instanceof UpstreamException upstream) {
            int status = upstream.status();
            // A 4xx is the caller's fault. A 429 is a quota decision, not a fault.
            if (status >= 400 && status < 500) {
                return false;
            }
            // 502/503/504 are retryable; a decode failure is not (the message is marked at the source).
            String message = upstream.getMessage();
            if (message != null && message.contains("cannot decode")) {
                return false;
            }
            return status >= 500;
        }
        return false;
    }
}
