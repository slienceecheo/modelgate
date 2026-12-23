package com.modelgate.adapters.support;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AdapterUrlsTest {

    @Test
    void joinsWithASingleSlash() {
        assertEquals("http://x/v1/chat", AdapterUrls.join("http://x", "/v1/chat"));
        assertEquals("http://x/v1/chat", AdapterUrls.join("http://x/", "/v1/chat"));
        assertEquals("http://x/v1/chat", AdapterUrls.join("http://x", "v1/chat"));
    }

    @Test
    void appendsAQueryStringVerbatim() {
        assertEquals("http://x/v1/models?key=abc",
                AdapterUrls.join("http://x", "/v1/models", "key=abc"));
    }

    @Test
    void handlesABlankBaseUrl() {
        assertEquals("/v1/chat", AdapterUrls.join(null, "/v1/chat"));
        assertEquals("/v1/chat", AdapterUrls.join("  ", "/v1/chat"));
    }
}
