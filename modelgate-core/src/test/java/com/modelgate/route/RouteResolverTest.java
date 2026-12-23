package com.modelgate.route;

import com.modelgate.control.ConfigSnapshot;
import com.modelgate.control.SnapshotHolder;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RouteResolverTest {

    private static ConfigSnapshot snapshot(boolean instanceEnabled) {
        return new ConfigSnapshot(
                List.of(new ConfigSnapshot.ServiceDef("stub", "openai", true)),
                List.of(new ConfigSnapshot.InstanceDef("stub-1", "stub", "http://127.0.0.1:9999",
                        "gpt-4o-mini", 1, instanceEnabled, null, Map.of())),
                List.of(new ConfigSnapshot.RouteDef("gpt-4o-mini", "stub", 1, true)),
                ConfigSnapshot.Tunables.defaults());
    }

    @Test
    void resolvesModelAliasToBackendInstances() {
        RouteResolver resolver = new RouteResolver(new SnapshotHolder(snapshot(true)));

        RoutingPlan plan = resolver.resolve("gpt-4o-mini");

        assertEquals("openai", plan.adapterType());
        assertEquals(1, plan.candidates().size());
        assertEquals("http://127.0.0.1:9999", plan.candidates().get(0).baseUrl());
    }

    @Test
    void unknownAliasThrows() {
        RouteResolver resolver = new RouteResolver(new SnapshotHolder(snapshot(true)));

        assertThrows(ModelNotFoundException.class, () -> resolver.resolve("nope"));
    }

    @Test
    void disabledInstanceIsNotACandidate() {
        RouteResolver resolver = new RouteResolver(new SnapshotHolder(snapshot(false)));

        assertThrows(NoAvailableInstanceException.class, () -> resolver.resolve("gpt-4o-mini"));
    }
}
