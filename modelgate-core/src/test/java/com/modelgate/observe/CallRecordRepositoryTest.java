package com.modelgate.observe;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = CallRecordRepositoryTest.TestConfig.class)
@Import(CallRecordRepository.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:callrecord;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class CallRecordRepositoryTest {

    @SpringBootApplication
    static class TestConfig {
    }

    @Autowired
    CallRecordRepository repository;

    private static CallRecord record(String id) {
        return new CallRecord(id, "key1", "gpt-4o-mini", "inst-1", "openai", false, 200,
                10, 5, BigDecimal.ZERO, "USD", 120L, 340L, null, Instant.now());
    }

    @Test
    void batchInsertThenPageAndCount() {
        repository.insertBatch(List.of(record("r1"), record("r2"), record("r3")));

        assertEquals(3, repository.count());
        List<CallRecord> page = repository.page(0, 2);
        assertEquals(2, page.size());
        assertEquals(200, page.get(0).status());
    }

    @Test
    void insertOfAnEmptyBatchIsANoOp() {
        repository.insertBatch(List.of());
        assertEquals(0, repository.count());
    }

    @Test
    void pageIsOrderedNewestFirst() {
        repository.insertBatch(List.of(record("older"), record("newer")));

        List<CallRecord> page = repository.page(0, 10);

        assertEquals(List.of("newer", "older"),
                page.stream().map(CallRecord::requestId).toList());
    }

    @Test
    void costIsPersistedAndSummed() {
        CallRecord priced = new CallRecord("r1", "k", "m", "i", "openai", false, 200,
                10, 5, new BigDecimal("0.123456"), "USD", null, 5L, null, Instant.now());
        repository.insertBatch(List.of(priced, record("r2")));

        assertEquals(0, new BigDecimal("0.123456").compareTo(repository.totalCost()));
    }
}
