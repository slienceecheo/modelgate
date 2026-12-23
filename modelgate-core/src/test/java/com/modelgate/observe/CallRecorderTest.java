package com.modelgate.observe;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = CallRecorderTest.TestConfig.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:callrec;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class CallRecorderTest {

    @SpringBootApplication
    static class TestConfig {

        @Bean
        CallRecordRepository callRecordRepository(org.springframework.jdbc.core.simple.JdbcClient jdbc) {
            return new CallRecordRepository(jdbc);
        }

        @Bean
        MetricsRecorder metricsRecorder() {
            return new MetricsRecorder(new SimpleMeterRegistry());
        }
    }

    @Autowired
    CallRecordRepository repository;
    @Autowired
    MetricsRecorder metrics;

    private CallRecorder recorder(int capacity) {
        return new CallRecorder(repository, metrics, capacity, 60_000L);
    }

    private static CallRecord record(String id) {
        return new CallRecord(id, "k", "m", "i", "openai", false, 200, 1, 1,
                BigDecimal.ZERO, "USD", null, 5L, null, Instant.now());
    }

    @Test
    void recordsAreWrittenOnFlush() {
        CallRecorder recorder = recorder(10);
        recorder.record(record("r1"));
        recorder.record(record("r2"));

        recorder.flushOnce();

        assertEquals(2, repository.count());
    }

    @Test
    void flushOfAnEmptyQueueIsANoOp() {
        CallRecorder recorder = recorder(10);

        recorder.flushOnce();

        assertEquals(0, repository.count());
    }

    @Test
    void dropsInsteadOfBlockingWhenTheQueueIsFull() {
        CallRecorder recorder = recorder(2);
        recorder.record(record("r1"));
        recorder.record(record("r2"));
        recorder.record(record("overflow"));   // must not block, must not throw

        recorder.flushOnce();

        assertEquals(2, repository.count());
        assertEquals(1, metrics.callRecordDroppedCount());
    }
}
