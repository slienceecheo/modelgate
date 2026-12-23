package com.modelgate.observe;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * One completed call, as it is written to {@code call_record}.
 *
 * <p>{@code model} is the upstream model name ({@code instance.modelName()}), not the public routing alias:
 * the tokens charged are the upstream ones, and an alias can be re-pointed at a different upstream at any time.
 *
 * <p>{@code cost} and {@code currency} are a snapshot taken when the call finished. Prices change; a bill must
 * not.
 */
public record CallRecord(
        String requestId,
        String apiKeyId,
        String model,
        String instanceName,
        String adapterType,
        boolean stream,
        int status,
        int promptTokens,
        int completionTokens,
        BigDecimal cost,
        String currency,
        Long ttftMs,
        Long durationMs,
        String errorCode,
        Instant createdAt) {

    public CallRecord {
        cost = cost == null ? BigDecimal.ZERO : cost;
    }
}
