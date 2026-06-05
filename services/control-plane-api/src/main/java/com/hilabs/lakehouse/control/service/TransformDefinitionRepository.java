package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.model.TransformDefinition;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.postgresql.util.PGobject;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Store for no-code transform definitions in {@code control_plane.transform_definition}.
 * Each row is keyed by {@code id}; the full {@link TransformDefinition} is held
 * authoritatively in the {@code definition} JSONB column, with
 * {@code id}/{@code layer}/{@code target_table}/{@code enabled} denormalized into
 * their own columns for cheap filtering.
 *
 * <p><b>Degrades gracefully.</b> The {@code controlPlaneJdbc} template is
 * {@code null} when {@code control-plane.db.url} is unset, and the table may not
 * exist yet if {@code infra/postgres/init.sql} hasn't been re-run. We create the
 * table on init (best-effort) and, on any later DB failure, transparently fall
 * back to an in-process {@link ConcurrentHashMap} so the endpoints keep working
 * (per-process, lost on restart) instead of 500-ing. This mirrors
 * {@link TopologyCustomizationRepository}.
 */
@Slf4j
@Repository
public class TransformDefinitionRepository {

    private static final String DDL_TABLE =
            "CREATE TABLE IF NOT EXISTS transform_definition ("
                    + "  id           TEXT PRIMARY KEY,"
                    + "  layer        TEXT NOT NULL,"
                    + "  target_table TEXT NOT NULL,"
                    + "  definition   JSONB NOT NULL,"
                    + "  enabled      BOOLEAN NOT NULL DEFAULT TRUE,"
                    + "  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),"
                    + "  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()"
                    + ")";

    private static final String DDL_INDEX =
            "CREATE INDEX IF NOT EXISTS ix_transform_def_layer ON transform_definition(layer)";

    /** Nullable on purpose — absent control-plane datasource ⇒ in-memory only. */
    @Nullable
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    /** In-memory fallback (also the source of truth when the DB is unavailable). */
    private final Map<String, TransformDefinition> memory = new ConcurrentHashMap<>();

    /** Flips to false the first time a DB op fails, so we stop hammering a missing table. */
    private volatile boolean dbUsable;

    public TransformDefinitionRepository(
            @Qualifier("controlPlaneJdbc") @Nullable JdbcTemplate controlPlaneJdbc,
            ObjectMapper mapper) {
        this.jdbc = controlPlaneJdbc;
        this.mapper = mapper;
        this.dbUsable = controlPlaneJdbc != null;
    }

    /** Best-effort schema bootstrap — the running DB won't re-run init.sql. */
    @PostConstruct
    void ensureSchema() {
        if (!dbUsable) {
            return;
        }
        try {
            jdbc.execute(DDL_TABLE);
            jdbc.execute(DDL_INDEX);
            log.info("transform_definition: schema ready");
        } catch (Exception e) {
            degrade("ensureSchema", e);
        }
    }

    // ---------------------------------------------------------------------
    //  Public API
    // ---------------------------------------------------------------------

    /** All definitions (optionally filtered by layer), id-ordered. */
    public List<TransformDefinition> list(@Nullable String layerOrNull) {
        if (dbUsable) {
            try {
                return queryList(layerOrNull, false);
            } catch (Exception e) {
                degrade("list", e);
            }
        }
        return fromMemory(layerOrNull, false);
    }

    /** Enabled-only definitions (optionally filtered by layer) — what the Spark engine reads. */
    public List<TransformDefinition> listEnabled(@Nullable String layerOrNull) {
        if (dbUsable) {
            try {
                return queryList(layerOrNull, true);
            } catch (Exception e) {
                degrade("listEnabled", e);
            }
        }
        return fromMemory(layerOrNull, true);
    }

    /** A single definition by id, if present. */
    public Optional<TransformDefinition> get(String id) {
        if (dbUsable) {
            try {
                return Optional.ofNullable(jdbc.query(
                        "SELECT definition, updated_at FROM transform_definition WHERE id = ?",
                        rs -> rs.next() ? rowToDefinition(rs.getString("definition"), rs.getTimestamp("updated_at")) : null,
                        id));
            } catch (Exception e) {
                degrade("get", e);
            }
        }
        return Optional.ofNullable(memory.get(id));
    }

    /** Upsert by id; returns the stored definition stamped with the save time. */
    public TransformDefinition upsert(TransformDefinition d) {
        long now = System.currentTimeMillis();
        TransformDefinition stamped = d.withUpdatedAt(now);
        if (dbUsable) {
            try {
                upsertToDb(d, now);
                return stamped;
            } catch (Exception e) {
                degrade("upsert", e);
            }
        }
        memory.put(d.id(), stamped);
        return stamped;
    }

    /** Delete a definition by id (DB row + in-memory copy). */
    public void delete(String id) {
        if (dbUsable) {
            try {
                jdbc.update("DELETE FROM transform_definition WHERE id = ?", id);
            } catch (Exception e) {
                degrade("delete", e);
            }
        }
        memory.remove(id);
    }

    // ---------------------------------------------------------------------
    //  DB-backed implementations
    // ---------------------------------------------------------------------

    private List<TransformDefinition> queryList(@Nullable String layerOrNull, boolean enabledOnly) {
        StringBuilder sql = new StringBuilder(
                "SELECT definition, updated_at FROM transform_definition WHERE 1 = 1");
        List<Object> args = new ArrayList<>();
        if (layerOrNull != null && !layerOrNull.isBlank()) {
            sql.append(" AND layer = ?");
            args.add(layerOrNull);
        }
        if (enabledOnly) {
            sql.append(" AND enabled = TRUE");
        }
        sql.append(" ORDER BY id");
        return jdbc.query(sql.toString(),
                (rs, rowNum) -> rowToDefinition(rs.getString("definition"), rs.getTimestamp("updated_at")),
                args.toArray());
    }

    private void upsertToDb(TransformDefinition d, long nowMillis) throws Exception {
        PGobject jsonb = new PGobject();
        jsonb.setType("jsonb");
        // Persist the definition payload — updated_at is column-owned.
        jsonb.setValue(mapper.writeValueAsString(d.withUpdatedAt(null)));
        boolean enabled = d.enabled() == null || d.enabled();
        jdbc.update(
                "INSERT INTO transform_definition "
                        + "(id, layer, target_table, definition, enabled, updated_at) "
                        + "VALUES (?, ?, ?, ?, ?, ?) "
                        + "ON CONFLICT (id) DO UPDATE SET "
                        + "layer = EXCLUDED.layer, "
                        + "target_table = EXCLUDED.target_table, "
                        + "definition = EXCLUDED.definition, "
                        + "enabled = EXCLUDED.enabled, "
                        + "updated_at = now()",
                d.id(), d.layer(), d.targetTable(), jsonb, enabled, new Timestamp(nowMillis));
    }

    /** Parse the {@code definition} jsonb and stamp {@code updatedAt} from the column. */
    private TransformDefinition rowToDefinition(@Nullable String json, @Nullable Timestamp ts) {
        TransformDefinition parsed = deserialize(json);
        return parsed.withUpdatedAt(ts == null ? null : ts.getTime());
    }

    @Nullable
    private TransformDefinition deserialize(@Nullable String json) {
        if (json == null || json.isBlank()) {
            return null;
        }
        try {
            return mapper.readValue(json, TransformDefinition.class);
        } catch (Exception e) {
            log.warn("transform_definition: stored JSON is unreadable, skipping: {}", e.toString());
            return null;
        }
    }

    // ---------------------------------------------------------------------
    //  In-memory fallback
    // ---------------------------------------------------------------------

    private List<TransformDefinition> fromMemory(@Nullable String layerOrNull, boolean enabledOnly) {
        return memory.values().stream()
                .filter(d -> layerOrNull == null || layerOrNull.isBlank() || layerOrNull.equals(d.layer()))
                .filter(d -> !enabledOnly || d.enabled() == null || d.enabled())
                .sorted(Comparator.comparing(TransformDefinition::id))
                .toList();
    }

    /** First DB failure (e.g. relation does not exist) ⇒ permanently fall back to memory. */
    private void degrade(String op, Exception e) {
        if (dbUsable) {
            log.warn("transform_definition: control-plane DB {} failed ({}); "
                    + "falling back to in-memory store for this process", op, e.toString());
            dbUsable = false;
        }
    }
}
