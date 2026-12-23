package com.modelgate.observe;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Write and read {@code call_record}.
 *
 * <p>Batch insert is one multi-row {@code INSERT}: the recorder flushes up to a few hundred rows every half
 * second, and a round trip per row would cost more than the rows are worth.
 */
@Component
public class CallRecordRepository {

    private static final String COLUMNS =
            "request_id, api_key_id, model, instance_name, adapter_type, stream, status, "
                    + "prompt_tokens, completion_tokens, cost, currency, ttft_ms, duration_ms, error_code, created_at";

    private final JdbcClient jdbc;

    public CallRecordRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public void insertBatch(List<CallRecord> records) {
        if (records == null || records.isEmpty()) {
            return;
        }
        String placeholders = IntStream.range(0, records.size())
                .mapToObj(i -> "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
                .collect(Collectors.joining(", "));
        String sql = "INSERT INTO call_record (" + COLUMNS + ") VALUES " + placeholders;

        JdbcClient.StatementSpec spec = jdbc.sql(sql);
        for (CallRecord record : records) {
            spec = spec.params(
                    record.requestId(),
                    record.apiKeyId(),
                    record.model(),
                    record.instanceName(),
                    record.adapterType(),
                    record.stream(),
                    record.status(),
                    record.promptTokens(),
                    record.completionTokens(),
                    record.cost(),
                    record.currency(),
                    record.ttftMs(),
                    record.durationMs(),
                    record.errorCode(),
                    Timestamp.from(record.createdAt() == null ? Instant.now() : record.createdAt()));
        }
        spec.update();
    }

    public List<CallRecord> page(int offset, int limit) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM call_record ORDER BY id DESC LIMIT ? OFFSET ?")
                .params(Math.max(0, limit), Math.max(0, offset))
                .query((rs, rowNum) -> map(rs))
                .list();
    }

    public long count() {
        Long total = jdbc.sql("SELECT COUNT(*) FROM call_record").query(Long.class).single();
        return total == null ? 0 : total;
    }

    public BigDecimal totalCost() {
        BigDecimal total = jdbc.sql("SELECT COALESCE(SUM(cost), 0) FROM call_record")
                .query(BigDecimal.class)
                .single();
        return total == null ? BigDecimal.ZERO : total;
    }

    private static CallRecord map(ResultSet rs) throws SQLException {
        Timestamp createdAt = rs.getTimestamp("created_at");
        long ttft = rs.getLong("ttft_ms");
        Long ttftMs = rs.wasNull() ? null : ttft;
        long duration = rs.getLong("duration_ms");
        Long durationMs = rs.wasNull() ? null : duration;
        return new CallRecord(
                rs.getString("request_id"),
                rs.getString("api_key_id"),
                rs.getString("model"),
                rs.getString("instance_name"),
                rs.getString("adapter_type"),
                rs.getBoolean("stream"),
                rs.getInt("status"),
                rs.getInt("prompt_tokens"),
                rs.getInt("completion_tokens"),
                rs.getBigDecimal("cost"),
                rs.getString("currency"),
                ttftMs,
                durationMs,
                rs.getString("error_code"),
                createdAt == null ? null : createdAt.toInstant());
    }
}
