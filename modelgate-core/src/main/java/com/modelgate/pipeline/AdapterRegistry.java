package com.modelgate.pipeline;

import com.modelgate.spi.ProtocolAdapter;
import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Maps a configured adapter type onto the implementation that speaks it. A missing implementation is a
 * configuration error, not a request error, so it surfaces as {@link IllegalStateException}.
 */
@Component
public class AdapterRegistry {

    private final Map<String, ProtocolAdapter> byType;

    public AdapterRegistry(List<ProtocolAdapter> adapters) {
        Map<String, ProtocolAdapter> map = new LinkedHashMap<>();
        for (ProtocolAdapter adapter : adapters) {
            map.put(adapter.type(), adapter);
        }
        this.byType = Map.copyOf(map);
    }

    public ProtocolAdapter byType(String type) {
        ProtocolAdapter adapter = byType.get(type);
        if (adapter == null) {
            throw new IllegalStateException("no adapter registered for type: " + type);
        }
        return adapter;
    }

    public boolean supports(String type) {
        return byType.containsKey(type);
    }
}
