package com.modelgate.observe;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class MetricsRecorderTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final MetricsRecorder recorder = new MetricsRecorder(registry);

    @Test
    void recordsARequestTimerWithItsTags() {
        recorder.recordRequest("svc", "inst", "openai", true,
                MetricsRecorder.Outcome.SUCCESS, 1_500_000L);

        Timer timer = registry.find("gateway.request.duration").tags(
                "service", "svc", "instance", "inst", "adapter", "openai", "stream", "true",
                "outcome", "success").timer();

        assertNotNull(timer);
        assertEquals(1, timer.count());
        assertTrue(timer.totalTime(java.util.concurrent.TimeUnit.MILLISECONDS) >= 1.4);
    }

    @Test
    void aRequestThatNeverReachedAnInstanceUsesEmptyTags() {
        recorder.recordRequest("svc", "", "", false, MetricsRecorder.Outcome.REJECTED, 1_000L);

        Timer timer = registry.find("gateway.request.duration")
                .tags("outcome", "rejected", "instance", "", "adapter", "").timer();

        assertNotNull(timer, "Micrometer does not accept a null tag value; empty string is how 'n/a' is said");
    }

    @Test
    void countsTokensSeparatelyByDirection() {
        recorder.recordTokens("gpt-4o-mini", 10, 5);

        Counter prompt = registry.find("gateway.tokens")
                .tags("model", "gpt-4o-mini", "type", "prompt").counter();
        Counter completion = registry.find("gateway.tokens")
                .tags("model", "gpt-4o-mini", "type", "completion").counter();

        assertNotNull(prompt);
        assertNotNull(completion);
        assertEquals(10, prompt.count());
        assertEquals(5, completion.count());
    }

    @Test
    void countsRateLimitRejectionsByScope() {
        recorder.recordRateLimited("api_key");

        assertEquals(1, registry.find("gateway.ratelimit.rejected")
                .tags("scope", "api_key").counter().count());
    }

    @Test
    void metricsFailureDoesNotBreakTheRequest() {
        MetricsRecorder broken = new MetricsRecorder(new SimpleMeterRegistry() {
            @Override
            public Timer timer(String name, String... tags) {
                throw new IllegalStateException("meter registry is down");
            }

            @Override
            public Counter counter(String name, String... tags) {
                throw new IllegalStateException("meter registry is down");
            }
        });

        assertDoesNotThrow(() -> broken.recordRequest("s", "i", "openai", false,
                MetricsRecorder.Outcome.SUCCESS, 1L));
        assertDoesNotThrow(() -> broken.recordTokens("m", 1, 1));
        assertDoesNotThrow(() -> broken.recordRateLimited("instance"));
        assertDoesNotThrow(() -> broken.recordFirstToken("m", 1L));
        assertDoesNotThrow(broken::recordClientDisconnect);
    }
}
