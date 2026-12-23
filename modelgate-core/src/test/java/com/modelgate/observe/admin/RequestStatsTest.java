package com.modelgate.observe.admin;

import com.modelgate.observe.MetricsRecorder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The overview's headline numbers, pinned against the ways they can lie.
 *
 * <p>Two of these were real defects caught in review. The error count used to leave out every 429 — a
 * rate-limited request is refused before the request timer is written, so it never appeared in the totals. And
 * P95 used to be the median over the per-tag timers, which a handful of slow failures could outvote: with 41
 * fast successes and 5 slow failures, the old code reported the failure timer's 26 ms instead of the real 3 ms.
 */
class RequestStatsTest {

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final MetricsRecorder recorder = new MetricsRecorder(meters);
    private final AdminStateController controller = new AdminStateController(
            null, null, null, null, null, null, meters, null);

    /**
     * The old code sorted the per-timer P95 values and took the middle one, so one slow failure timer beside
     * one fast success timer reported the failure latency. Here 100 fast successes and 5 slow failures give a
     * true P95 of 3 ms (the 100th of 105 values): the median-of-timers would have reported the failure timer.
     */
    @Test
    void aFewSlowFailuresDoNotDragTheGatewayP95() {
        for (int i = 0; i < 100; i++) {
            recorder.recordRequest("svc", "i-1", "openai", false,
                    MetricsRecorder.Outcome.SUCCESS, 3_000_000L);
        }
        for (int i = 0; i < 5; i++) {
            recorder.recordRequest("svc", "i-1", "openai", false,
                    MetricsRecorder.Outcome.FAILURE, 26_000_000L);
        }

        AdminStateController.RequestStats stats = controller.requestStats();

        assertTrue(stats.p95Ms() < 10.0,
                "P95 over 100 fast and 5 slow requests is the fast one (~3ms), not the failure timer (26ms), got "
                        + stats.p95Ms());
    }

    @Test
    void rejectionsAreErrorsAndCancellationsAreNot() {
        recorder.recordRequest("s", "i", "openai", false, MetricsRecorder.Outcome.SUCCESS, 1_000_000L);
        recorder.recordRequest("s", "i", "openai", false, MetricsRecorder.Outcome.FAILURE, 1_000_000L);
        recorder.recordRequest("", "", "", false, MetricsRecorder.Outcome.REJECTED, 1_000_000L);
        recorder.recordRequest("s", "i", "openai", true, MetricsRecorder.Outcome.CANCELLED, 1_000_000L);

        AdminStateController.RequestStats stats = controller.requestStats();

        assertEquals(4, stats.count(), "every outcome counts as a request");
        assertEquals(2, stats.errors(), "failure + rejected are errors");
        assertEquals(1, stats.cancelled(), "a client disconnect is reported separately");
    }

    @Test
    void thePercentileComesFromTheUntaggedRollUp() {
        for (int i = 0; i < 10; i++) {
            recorder.recordRequest("s", "i", "openai", false, MetricsRecorder.Outcome.SUCCESS, 5_000_000L);
        }

        assertTrue(meters.find("gateway.request.latency").timer() != null,
                "percentiles must come from one untagged timer, not from a median over per-tag timers");
        AdminStateController.RequestStats stats = controller.requestStats();
        assertTrue(stats.p50Ms() > 0 && stats.p95Ms() > 0, "percentiles are populated once requests exist");
        assertTrue(stats.qps() > 0, "qps is requests over uptime");
    }

    @Test
    void noTrafficMeansZeroesNotNaN() {
        AdminStateController.RequestStats stats = controller.requestStats();

        assertEquals(0, stats.count());
        assertEquals(0, stats.errors());
        assertEquals(0.0, stats.p95Ms());
        assertTrue(stats.qps() >= 0.0);
    }
}
