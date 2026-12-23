package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.modelgate.ratelimit.RateLimitRule;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConfigPayloadTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private static ConfigSnapshot snapshot() {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("svc", "openai", "swrr", true)),
                List.of(new ConfigSnapshot.InstanceDef("a", "svc", "http://a", "m", 2, true, "/health", Map.of())),
                List.of(new ConfigSnapshot.RouteDef("alias", "svc", 1, true)),
                ConfigSnapshot.Tunables.defaults(),
                List.of(new RateLimitRule("instance", "a", "sliding-window", 10, 1_000, 0)));
    }

    @Test
    void roundTripsThroughJson() throws Exception {
        String json = ConfigPayload.toJson(mapper, snapshot());

        ConfigSnapshot parsed = ConfigPayload.fromJson(mapper, json, snapshot());

        assertEquals(1, parsed.services().size());
        assertEquals("openai", parsed.services().get(0).adapterType());
        assertEquals(2, parsed.instances().get(0).weight());
        assertEquals("/health", parsed.instances().get(0).healthPath());
        assertEquals(1, parsed.rateLimits().size());
        assertEquals(10, parsed.rateLimits().get(0).limit());
        assertEquals(ConfigSnapshot.Tunables.defaults(), parsed.tunables());
    }

    @Test
    void missingSectionsFallBackToTheGivenSnapshot() throws Exception {
        ConfigSnapshot fallback = snapshot();

        ConfigSnapshot parsed = ConfigPayload.fromJson(mapper, "{\"routes\":[]}", fallback);

        assertEquals(fallback.services(), parsed.services());
        assertEquals(fallback.instances(), parsed.instances());
        assertTrue(parsed.routes().isEmpty(), "an explicit empty array must win over the fallback");
        assertEquals(fallback.tunables(), parsed.tunables());
    }

    @Test
    void unknownFieldsAreIgnored() throws Exception {
        ConfigSnapshot parsed = ConfigPayload.fromJson(mapper,
                "{\"services\":[],\"somethingNew\":{\"a\":1}}", snapshot());

        assertTrue(parsed.services().isEmpty());
    }
}
