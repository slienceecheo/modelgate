package com.modelgate.ratelimit;

/**
 * One rate limit rule, as configured.
 *
 * @param scope     {@code instance} or {@code api_key}
 * @param target    what the rule applies to: an instance name, an api-key identity, or {@code *} for all
 * @param algorithm which limiter to use; blank means {@code sliding-window}
 * @param limit     requests allowed per window
 * @param windowMs  window length in milliseconds
 * @param warmupMs  if positive, the limit ramps up from 1 to {@code limit} over this many milliseconds
 *                  starting at the rule's first request; 0 means no ramp
 */
public record RateLimitRule(
        String scope,
        String target,
        String algorithm,
        long limit,
        long windowMs,
        long warmupMs) {

    public static final String SCOPE_INSTANCE = "instance";
    public static final String SCOPE_API_KEY = "api_key";
    public static final String TARGET_ALL = "*";

    public RateLimitRule {
        scope = scope == null || scope.isBlank() ? SCOPE_INSTANCE : scope;
        target = target == null || target.isBlank() ? TARGET_ALL : target;
        algorithm = algorithm == null || algorithm.isBlank() ? "sliding-window" : algorithm;
        if (limit <= 0) {
            throw new IllegalArgumentException("rate limit must be positive: " + limit);
        }
        if (windowMs <= 0) {
            windowMs = 1_000;
        }
    }

    public static RateLimitRule perSecond(String target, long limit) {
        return new RateLimitRule(SCOPE_INSTANCE, target, "sliding-window", limit, 1_000, 0);
    }

    /** Whether this rule applies to the given instance name. */
    public boolean matchesInstance(String instanceName) {
        return SCOPE_INSTANCE.equals(scope)
                && (TARGET_ALL.equals(target) || target.equals(instanceName));
    }

    /** Whether this rule applies to the given api-key identity. */
    public boolean matchesApiKey(String apiKeyId) {
        return SCOPE_API_KEY.equals(scope)
                && apiKeyId != null
                && (TARGET_ALL.equals(target) || target.equals(apiKeyId));
    }
}
