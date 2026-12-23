package com.modelgate.spi;

import java.util.Map;

/**
 * Read-only view of one upstream endpoint, as seen by a protocol adapter.
 */
public record InstanceView(
        String name,
        String service,
        String baseUrl,
        String modelName,
        int weight,
        boolean enabled,
        Map<String, String> headers) {

    public InstanceView {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }
}
