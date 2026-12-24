package com.modelgate.pipeline;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The retry policy, which is where getting it wrong does the most damage.
 *
 * <p>Retrying the wrong failure sends the caller's mistake again, or replays an answer the caller already saw
 * the beginning of. The two directions are pinned separately here.
 */
class RetryPolicyTest {

    @Test
    void aTransportFailureIsRetryable() {
        assertTrue(RetryPolicy.isRetryable(new UpstreamException(502, "upstream unreachable", null)));
    }

    @Test
    void everyFiveHundredIsRetryable() {
        for (int status : new int[] {500, 502, 503, 504}) {
            assertTrue(RetryPolicy.isRetryable(new UpstreamException(status, "body")),
                    "a " + status + " means the upstream tried and failed");
        }
    }

    @Test
    void aTimeoutIsRetryable() {
        assertTrue(RetryPolicy.isRetryable(
                new UpstreamTimeoutException(UpstreamTimeoutException.Phase.FIRST_TOKEN, 100)));
        assertTrue(RetryPolicy.isRetryable(
                new UpstreamTimeoutException(UpstreamTimeoutException.Phase.IDLE, 100)));
    }

    /**
     * The caller's mistake is not the upstream's fault. Resending the same bad request produces the same error
     * and multiplies the upstream work for nothing.
     */
    @Test
    void fourHundredsAreNotRetryable() {
        for (int status : new int[] {400, 401, 403, 404, 422}) {
            assertFalse(RetryPolicy.isRetryable(new UpstreamException(status, "body")),
                    "a " + status + " is the caller's fault");
        }
    }

    /** Retrying a quota refusal is how a rate limiter stops meaning anything. */
    @Test
    void aRateLimitIsNotRetryable() {
        assertFalse(RetryPolicy.isRetryable(new UpstreamException(429, "slow down")));
        assertFalse(RetryPolicy.isRetryable(new RateLimitExceededException(
                java.time.Duration.ofSeconds(1), "i-1")));
    }

    /**
     * A decode failure means the upstream answered with something we cannot parse. A retry would probably
     * produce the same body; if it produced a different one, the caller would see two different answers for one
     * request.
     */
    @Test
    void aDecodeFailureIsNotRetryable() {
        assertFalse(RetryPolicy.isRetryable(new UpstreamException(502, "cannot decode upstream response", null)));
    }

    @Test
    void aNonUpstreamErrorIsNotRetryable() {
        assertFalse(RetryPolicy.isRetryable(new com.modelgate.route.ModelNotFoundException("nope")));
        assertFalse(RetryPolicy.isRetryable(new com.modelgate.route.NoAvailableInstanceException("openai")));
        assertFalse(RetryPolicy.isRetryable(new IllegalStateException("bug")));
        assertFalse(RetryPolicy.isRetryable(null));
    }
}
