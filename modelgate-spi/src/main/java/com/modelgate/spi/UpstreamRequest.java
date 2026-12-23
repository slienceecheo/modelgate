package com.modelgate.spi;

import java.util.Map;

public record UpstreamRequest(String url, Map<String, String> headers, String jsonBody) {

    public UpstreamRequest {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }
}
