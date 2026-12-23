package com.modelgate.ratelimit.redis;

/**
 * The Lua scripts, kept in one place so the return-value contract is documented next to the code that reads it.
 *
 * <p><b>Return value contract (identical for both scripts).</b> Three disjoint ranges:
 * <ul>
 *   <li>{@code >= 0} — admitted, the value is the remaining quota</li>
 *   <li>{@code <= -2} — refused, {@code retryAfter = (-value - 1)} milliseconds</li>
 *   <li>{@code -1} — produced by the Java side only (eval error return), means the Redis call failed and the
 *       limiter fails open</li>
 * </ul>
 * A refusal therefore never returns {@code -1}: it is {@code -(wait + 1)} with {@code wait >= 1}. The first
 * draft used {@code -wait}, which collided with the failure sentinel whenever the wait rounded to one
 * millisecond.
 *
 * <p><b>Time.</b> Both scripts read {@code redis.call('TIME')} rather than accepting a timestamp from the
 * caller. Application clocks drift between replicas; a window boundary computed from a local clock is a
 * different instant on each replica, which lets the effective window be stretched by the clock skew. Redis
 * server time is one clock for everyone.
 */
final class LuaScripts {

    private LuaScripts() {
    }

    /** Exact sliding window over a sorted set: one member per admitted request. */
    static final String ZSET_SLIDING_WINDOW = String.join("\n",
            "local t = redis.call('TIME')",
            "local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)",
            "local window = tonumber(ARGV[1])",
            "local limit = tonumber(ARGV[2])",
            "local member = ARGV[3]",
            "redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)",
            "local count = redis.call('ZCARD', KEYS[1])",
            "if count < limit then",
            "  redis.call('ZADD', KEYS[1], now, member)",
            "  redis.call('PEXPIRE', KEYS[1], window * 2)",
            "  return limit - count - 1",
            "end",
            "local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')",
            "local wait = 1",
            "if oldest[2] then",
            "  wait = math.max(1, tonumber(oldest[2]) + window - now)",
            "end",
            "return -(wait + 1)");

    /**
     * Bucketed approximation: a fixed number of counter keys, the newest bucket exact and the oldest one
     * weighted by how much of it still lies in the window. Memory is constant per counter rather than
     * proportional to the limit.
     */
    static final String SUB_BUCKET_WINDOW = String.join("\n",
            "local t = redis.call('TIME')",
            "local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)",
            "local window = tonumber(ARGV[1])",
            "local limit = tonumber(ARGV[2])",
            "local buckets = tonumber(ARGV[3])",
            "local bucket = math.max(1, math.floor(window / buckets))",
            "local nowBucket = math.floor(now / bucket)",
            "local prefix = KEYS[1]",
            "local total = 0",
            "local i",
            "for i = 0, buckets - 1 do",
            "  local b = nowBucket - i",
            "  local v = tonumber(redis.call('GET', prefix .. ':' .. b) or '0')",
            "  if i == buckets - 1 then",
            "    local elapsed = now - b * bucket",
            "    local weight = math.max(0, 1 - elapsed / window)",
            "    v = math.floor(v * weight)",
            "  end",
            "  total = total + v",
            "end",
            "if total < limit then",
            "  local key = prefix .. ':' .. nowBucket",
            "  redis.call('INCR', key)",
            "  redis.call('PEXPIRE', key, window * 2)",
            "  return limit - total - 1",
            "end",
            "return -(math.max(1, bucket) + 1)");
}
