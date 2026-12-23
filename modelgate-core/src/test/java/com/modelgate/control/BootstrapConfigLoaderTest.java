package com.modelgate.control;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BootstrapConfigLoaderTest {

    @Test
    void mapsBootstrapPropertiesIntoSnapshot() {
        BootstrapProperties props = new BootstrapProperties(
                List.of(new BootstrapProperties.ServiceProps("stub", "openai", null, null)),
                List.of(new BootstrapProperties.InstanceProps("stub-1", "stub",
                        "http://127.0.0.1:9999", "gpt-4o-mini", null, null, null, null)),
                List.of(new BootstrapProperties.RouteProps("gpt-4o-mini", "stub", null, null)),
                null,
                null);

        ConfigSnapshot snapshot = new BootstrapConfigLoader(props).load();

        assertEquals(1, snapshot.services().size());
        assertTrue(snapshot.services().get(0).enabled());
        assertEquals(1, snapshot.instances().size());
        assertEquals(1, snapshot.instances().get(0).weight());
        assertTrue(snapshot.instances().get(0).enabled());
        assertEquals(Map.of(), snapshot.instances().get(0).headers());
        assertTrue(snapshot.routes().get(0).enabled());
        assertEquals(ConfigSnapshot.Tunables.defaults(), snapshot.tunables());
    }

    @Test
    void emptyBootstrapYieldsEmptySnapshotWithDefaultTunables() {
        ConfigSnapshot snapshot = new BootstrapConfigLoader(
                new BootstrapProperties(null, null, null, null, null)).load();

        assertTrue(snapshot.services().isEmpty());
        assertTrue(snapshot.instances().isEmpty());
        assertEquals(ConfigSnapshot.Tunables.defaults(), snapshot.tunables());
    }

    @Test
    void rateLimitRulesAreLoadedAndInvalidOnesSkipped() {
        BootstrapProperties props = new BootstrapProperties(null, null, null, null,
                List.of(new BootstrapProperties.RateLimitProps("instance", "a", "sliding-window", 10L, 1_000L, 0L),
                        new BootstrapProperties.RateLimitProps("instance", "b", "token-bucket", 0L, 1_000L, 0L)));

        ConfigSnapshot snapshot = new BootstrapConfigLoader(props).load();

        assertEquals(1, snapshot.rateLimits().size());
        assertEquals(10, snapshot.rateLimits().get(0).limit());
    }
}
