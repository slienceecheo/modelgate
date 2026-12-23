package com.modelgate.control;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * The {@code config_version} table: an append-only history of configuration snapshots.
 *
 * <p>One row is one complete payload. Nothing is ever updated or deleted — a change is a new row, and a
 * rollback is a new row that repeats an old payload. That keeps the history auditable and makes "what was
 * running at 14:02" a query rather than an archaeology exercise.
 */
@Component
public class ConfigVersionRepository {

    private final JdbcClient jdbc;

    public ConfigVersionRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<VersionRow> latest() {
        return jdbc.sql("SELECT version, payload, description, created_by, created_at "
                        + "FROM config_version ORDER BY version DESC LIMIT 1")
                .query((rs, rowNum) -> map(rs))
                .optional();
    }

    public Optional<VersionRow> byVersion(int version) {
        return jdbc.sql("SELECT version, payload, description, created_by, created_at "
                        + "FROM config_version WHERE version = ?")
                .param(version)
                .query((rs, rowNum) -> map(rs))
                .optional();
    }

    public int nextVersion() {
        Integer max = jdbc.sql("SELECT COALESCE(MAX(version), 0) FROM config_version")
                .query(Integer.class)
                .single();
        return (max == null ? 0 : max) + 1;
    }

    public void insert(int version, String payload, String description, String createdBy) {
        jdbc.sql("INSERT INTO config_version (version, payload, description, created_by, created_at) "
                        + "VALUES (?, ?, ?, ?, ?)")
                .param(version)
                .param(payload)
                .param(description)
                .param(createdBy)
                .param(Timestamp.from(Instant.now()))
                .update();
    }

    public List<Integer> versions() {
        return jdbc.sql("SELECT version FROM config_version ORDER BY version")
                .query(Integer.class)
                .list();
    }

    public List<VersionRow> all() {
        return jdbc.sql("SELECT version, payload, description, created_by, created_at "
                        + "FROM config_version ORDER BY version")
                .query((rs, rowNum) -> map(rs))
                .list();
    }

    private static VersionRow map(ResultSet rs) throws SQLException {
        Timestamp createdAt = rs.getTimestamp("created_at");
        return new VersionRow(
                rs.getInt("version"),
                rs.getString("payload"),
                rs.getString("description"),
                rs.getString("created_by"),
                createdAt == null ? null : createdAt.toInstant());
    }

    public record VersionRow(int version, String payload, String description, String createdBy,
            Instant createdAt) {
    }
}
