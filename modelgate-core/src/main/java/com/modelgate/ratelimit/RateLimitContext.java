package com.modelgate.ratelimit;

/**
 * The input to one rate-limit decision.
 *
 * @param apiKeyId     api-key identity (a hash, never the raw secret), or null when the caller supplied none
 * @param instanceName the instance this request is about to use
 * @param nowMillis    wall-clock time; unused by the Redis limiters, which read the server clock instead
 */
public record RateLimitContext(String apiKeyId, String instanceName, long nowMillis) {

    public static RateLimitContext at(String apiKeyId, String instanceName, long nowMillis) {
        return new RateLimitContext(apiKeyId, instanceName, nowMillis);
    }
}
