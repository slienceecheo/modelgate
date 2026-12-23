package com.modelgate.access;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Turns a raw API key into the identity the limiter counts against.
 *
 * <p>The raw secret is never used as a counter name: Redis keys show up in monitoring, in `KEYS` output and in
 * slow-query logs, so a key built from the secret would leak it. A truncated SHA-256 is enough to tell callers
 * apart without being reversible; sixteen hex characters make collisions between real keys irrelevant.
 */
public final class ApiKeyIdentity {

    private ApiKeyIdentity() {
    }

    /** The identity for a raw key, or null when the caller supplied none. */
    public static String of(String rawApiKey) {
        if (rawApiKey == null || rawApiKey.isBlank()) {
            return null;
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(rawApiKey.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                sb.append(String.format("%02x", digest[i]));
            }
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
