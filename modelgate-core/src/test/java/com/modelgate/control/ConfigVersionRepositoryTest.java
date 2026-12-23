package com.modelgate.control;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = ConfigVersionRepositoryTest.TestConfig.class)
@Import(ConfigVersionRepository.class)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgtest;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class ConfigVersionRepositoryTest {

    @org.springframework.boot.autoconfigure.SpringBootApplication
    static class TestConfig {
    }

    @Autowired
    ConfigVersionRepository repository;

    @Test
    void emptyTableReportsNoLatestAndVersionOneNext() {
        assertTrue(repository.latest().isEmpty());
        assertEquals(1, repository.nextVersion());
    }

    @Test
    void insertThenLatestReturnsTheNewest() {
        repository.insert(1, "{\"a\":1}", "first", "tester");
        repository.insert(2, "{\"a\":2}", "second", "tester");

        var latest = repository.latest().orElseThrow();
        assertEquals(2, latest.version());
        assertEquals("{\"a\":2}", latest.payload());
        assertEquals("second", latest.description());
        assertEquals("tester", latest.createdBy());
        assertNotNull(latest.createdAt());
        assertEquals(3, repository.nextVersion());
        assertEquals(List.of(1, 2), repository.versions());
    }

    @Test
    void byVersionReturnsTheExactRow() {
        repository.insert(1, "{\"a\":1}", "first", "tester");

        assertEquals(1, repository.byVersion(1).orElseThrow().version());
        assertTrue(repository.byVersion(9).isEmpty());
    }
}
