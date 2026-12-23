package com.modelgate.adapters.support;

/**
 * URL joining shared by the protocol adapters. One slash between base and path, never two, never none — a
 * doubled slash is a different route on some upstreams and a missing one is a 404 on most.
 */
public final class AdapterUrls {

    private AdapterUrls() {
    }

    public static String join(String baseUrl, String path) {
        return join(baseUrl, path, null);
    }

    public static String join(String baseUrl, String path, String query) {
        String base = baseUrl == null ? "" : baseUrl.trim();
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        String trimmedPath = path == null ? "" : path.trim();
        if (trimmedPath.startsWith("/")) {
            trimmedPath = trimmedPath.substring(1);
        }
        String joined = trimmedPath.isEmpty() ? base : base + "/" + trimmedPath;
        return query == null || query.isEmpty() ? joined : joined + "?" + query;
    }
}
