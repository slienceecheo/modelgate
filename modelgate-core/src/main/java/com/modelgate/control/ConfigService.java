package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

/**
 * Reads, writes and rolls back configuration versions.
 *
 * <p>Every write is a new row: {@link #rollbackTo} does not delete or rewrite anything, it reads an old
 * payload and appends it as the next version. The history stays intact, and "roll back the rollback" is just
 * another rollback.
 *
 * <p>Version numbers are allocated as {@code max + 1} and written as the primary key. Two concurrent writers
 * can compute the same number, and the second {@code INSERT} loses with a unique violation — so every append
 * retries on that violation, re-reading the maximum. The window is small and the retry is cheap; the
 * alternative would be a lock held across an admin round trip.
 */
@Service
public class ConfigService {

    private static final int MAX_APPEND_ATTEMPTS = 5;

    private final ConfigVersionRepository repository;
    private final ObjectMapper mapper;

    public ConfigService(ConfigVersionRepository repository, ObjectMapper mapper) {
        this.repository = repository;
        this.mapper = mapper;
    }

    /** The latest version number, or 0 when no version has ever been written. */
    public int currentVersion() {
        return repository.latest().map(ConfigVersionRepository.VersionRow::version).orElse(0);
    }

    /**
     * Load the newest version into the holder. An empty table leaves the holder untouched — a fresh
     * installation runs from its bootstrap configuration and no row is written for it.
     */
    public ConfigSnapshot loadLatest(SnapshotHolder holder) {
        return repository.latest()
                .map(row -> {
                    ConfigSnapshot snapshot = ConfigPayload.fromJson(mapper, row.payload(), holder.current());
                    holder.replace(snapshot);
                    return snapshot;
                })
                .orElseGet(holder::current);
    }

    /**
     * Write a new version. Callers broadcast the returned number after this returns.
     *
     * <p>Not {@code @Transactional}: the retry loop must see each attempt as its own auto-committed insert.
     * Inside one transaction a unique violation marks the transaction rollback-only, so the retry would fail
     * with a different error instead of re-reading the maximum.
     */
    public int publish(ConfigSnapshot snapshot, String description, String createdBy) {
        return append(ConfigPayload.toJson(mapper, snapshot), description, createdBy);
    }

    /**
     * Roll back to an old version by appending it as the newest. Unknown version numbers are rejected rather
     * than silently treating the request as a no-op.
     */
    public int rollbackTo(int version, String createdBy) {
        ConfigVersionRepository.VersionRow target = repository.byVersion(version)
                .orElseThrow(() -> new IllegalArgumentException("config version not found: " + version));
        return append(target.payload(), "rollback to version " + version, createdBy);
    }

    /**
     * Append a row, retrying when a concurrent writer took the same version number. The retry re-reads the
     * maximum, so it converges on the next free slot instead of failing the request.
     */
    private int append(String payload, String description, String createdBy) {
        for (int attempt = 0; attempt < MAX_APPEND_ATTEMPTS; attempt++) {
            int version = repository.nextVersion();
            try {
                repository.insert(version, payload, description, createdBy);
                return version;
            } catch (DataIntegrityViolationException conflict) {
                if (attempt == MAX_APPEND_ATTEMPTS - 1) {
                    throw conflict;
                }
            }
        }
        throw new IllegalStateException("could not append a config version after retries");
    }
}
