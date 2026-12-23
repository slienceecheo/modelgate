package com.modelgate.control;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Reads, writes and rolls back configuration versions.
 *
 * <p>Every write is a new row: {@link #rollbackTo} does not delete or rewrite anything, it reads an old
 * payload and appends it as the next version. The history stays intact, and "roll back the rollback" is just
 * another rollback.
 */
@Service
public class ConfigService {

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

    /** Write a new version. Callers broadcast the returned number after this returns. */
    @Transactional
    public int publish(ConfigSnapshot snapshot, String description, String createdBy) {
        int version = repository.nextVersion();
        repository.insert(version, ConfigPayload.toJson(mapper, snapshot), description, createdBy);
        return version;
    }

    /**
     * Roll back to an old version by appending it as the newest. Unknown version numbers are rejected rather
     * than silently treating the request as a no-op.
     */
    @Transactional
    public int rollbackTo(int version, String createdBy) {
        ConfigVersionRepository.VersionRow target = repository.byVersion(version)
                .orElseThrow(() -> new IllegalArgumentException("config version not found: " + version));

        ConfigSnapshot asSnapshot = ConfigPayload.fromJson(mapper, target.payload(),
                new ConfigSnapshot(null, null, null, null, null));
        int newVersion = repository.nextVersion();
        repository.insert(newVersion,
                ConfigPayload.toJson(mapper, asSnapshot),
                "rollback to version " + version,
                createdBy);
        return newVersion;
    }
}
