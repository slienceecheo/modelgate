package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@JdbcTest
@ContextConfiguration(classes = ConfigServiceTest.TestConfig.class)
@Import({ConfigVersionRepository.class, ConfigService.class})
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:cfgsvc;DB_CLOSE_DELAY=-1",
        "spring.flyway.enabled=true",
        "spring.flyway.locations=classpath:db/migration"
})
class ConfigServiceTest {

    @org.springframework.boot.autoconfigure.SpringBootApplication
    static class TestConfig {

        @Bean
        ObjectMapper objectMapper() {
            return new ObjectMapper();
        }
    }

    @Autowired
    ConfigService service;

    @Autowired
    ConfigVersionRepository repository;

    private static ConfigSnapshot snapshot(String serviceName, long limit) {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef(serviceName, "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", serviceName, "http://a", "m", 1, true, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("alias", serviceName, 1, true)),
                ConfigSnapshot.Tunables.defaults(),
                List.of(new RateLimitRule("instance", "a", "sliding-window", limit, 1_000, 0)));
    }

    @Test
    void publishWritesANewVersionAndCurrentVersionTracksIt() {
        assertEquals(0, service.currentVersion());

        int v1 = service.publish(snapshot("svc", 10), "first", "tester");
        int v2 = service.publish(snapshot("svc", 20), "second", "tester");

        assertEquals(1, v1);
        assertEquals(2, v2);
        assertEquals(2, service.currentVersion());
    }

    @Test
    void loadLatestReplacesTheHolder() {
        service.publish(snapshot("svc", 42), "first", "tester");
        SnapshotHolder holder = new SnapshotHolder(snapshot("bootstrap", 1));

        ConfigSnapshot loaded = service.loadLatest(holder);

        assertEquals("svc", loaded.services().get(0).name());
        assertEquals(42, holder.current().rateLimits().get(0).limit());
    }

    @Test
    void loadLatestOnAnEmptyTableLeavesTheHolderAloneAndWritesNothing() {
        SnapshotHolder holder = new SnapshotHolder(snapshot("bootstrap", 1));

        ConfigSnapshot loaded = service.loadLatest(holder);

        assertEquals("bootstrap", loaded.services().get(0).name());
        assertTrue(repository.latest().isEmpty(), "bootstrap must not be written as a version");
    }

    @Test
    void rollbackAppendsANewVersionRatherThanDeletingHistory() {
        int v1 = service.publish(snapshot("svc", 10), "first", "tester");
        service.publish(snapshot("svc", 20), "second", "tester");

        int v3 = service.rollbackTo(v1, "tester");

        assertEquals(3, v3);
        assertEquals(List.of(1, 2, 3), repository.versions());
        assertEquals(20, repository.byVersion(2).orElseThrow().payload().contains("20") ? 20 : -1);
    }

    @Test
    void rollbackToAMissingVersionIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> service.rollbackTo(99, "tester"));
    }
}
