package com.modelgate.control.admin;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;

/**
 * {@code api_key} table access.
 *
 * <p>The table was created in W3 but nothing has read it until now. The gateway does not authenticate callers
 * yet (out of scope per the spec); this is the registration surface the console needs, and the starting point
 * for the admission layer when it lands.
 */
@Component
public class ApiKeyRepository {

    private final JdbcClient jdbc;

    public ApiKeyRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<ApiKeyRow> list() {
        return jdbc.sql("SELECT id, key_hash, name, enabled FROM api_key ORDER BY id")
                .query((rs, rowNum) -> map(rs))
                .list();
    }

    public Optional<ApiKeyRow> byId(long id) {
        return jdbc.sql("SELECT id, key_hash, name, enabled FROM api_key WHERE id = ?")
                .param(id)
                .query((rs, rowNum) -> map(rs))
                .optional();
    }

    public Optional<ApiKeyRow> create(String keyHash, String name) {
        jdbc.sql("INSERT INTO api_key (key_hash, name, enabled) VALUES (?, ?, ?)")
                .params(keyHash, name, true)
                .update();
        return jdbc.sql("SELECT id, key_hash, name, enabled FROM api_key WHERE key_hash = ?")
                .param(keyHash)
                .query((rs, rowNum) -> map(rs))
                .optional();
    }

    public int delete(long id) {
        return jdbc.sql("DELETE FROM api_key WHERE id = ?").param(id).update();
    }

    public int setEnabled(long id, boolean enabled) {
        return jdbc.sql("UPDATE api_key SET enabled = ? WHERE id = ?")
                .params(enabled, id)
                .update();
    }

    private static ApiKeyRow map(ResultSet rs) throws SQLException {
        return new ApiKeyRow(
                rs.getLong("id"),
                rs.getString("key_hash"),
                rs.getString("name"),
                rs.getBoolean("enabled"));
    }

    public record ApiKeyRow(long id, String keyHash, String name, boolean enabled) {
    }
}
