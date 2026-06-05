package com.hilabs.lakehouse.control.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hilabs.lakehouse.control.model.TopologyOverlay;
import lombok.extern.slf4j.Slf4j;
import org.postgresql.util.PGobject;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Single-row store for the "Customize DAG" overlay, keyed {@code 'default'} in
 * {@code control_plane.topology_customization}.
 *
 * <p><b>Degrades gracefully.</b> The {@code controlPlaneJdbc} template is
 * {@code null} when {@code control-plane.db.url} is unset, and the table may not
 * exist yet if {@code infra/postgres/init.sql} hasn't been re-run. In either
 * case the repository transparently falls back to an in-process
 * {@link AtomicReference} so the endpoints keep working (per-process, lost on
 * restart) instead of 500-ing. This mirrors the degraded mode used by
 * {@code EventsService} for its optional audit datasource.
 */
@Slf4j
@Repository
public class TopologyCustomizationRepository {

    private static final String ROW_ID = "default";

    /** Nullable on purpose — absent control-plane datasource ⇒ in-memory only. */
    @Nullable
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;

    /** In-memory fallback (also the source of truth when the DB is unavailable). */
    private final AtomicReference<TopologyOverlay> memory = new AtomicReference<>();

    /** Flips to true the first time a DB op fails, so we stop hammering a missing table. */
    private volatile boolean dbUsable;

    public TopologyCustomizationRepository(
            @Qualifier("controlPlaneJdbc") @Nullable JdbcTemplate controlPlaneJdbc,
            ObjectMapper mapper) {
        this.jdbc = controlPlaneJdbc;
        this.mapper = mapper;
        this.dbUsable = controlPlaneJdbc != null;
    }

    /** The saved overlay, or empty if none is stored. */
    public TopologyOverlay load() {
        if (dbUsable) {
            try {
                return loadFromDb();
            } catch (Exception e) {
                degrade("load", e);
            }
        }
        TopologyOverlay mem = memory.get();
        return mem == null ? TopologyOverlay.empty() : mem;
    }

    /** Upsert the overlay (single row, id='default'); returns it stamped with the save time. */
    public TopologyOverlay save(TopologyOverlay overlay) {
        long now = System.currentTimeMillis();
        TopologyOverlay stamped = overlay.withUpdatedAt(now);
        if (dbUsable) {
            try {
                upsertToDb(overlay, now);
                return stamped;
            } catch (Exception e) {
                degrade("save", e);
            }
        }
        memory.set(stamped);
        return stamped;
    }

    /** Clear any saved overlay (DB row + in-memory copy). */
    public void clear() {
        if (dbUsable) {
            try {
                jdbc.update("DELETE FROM topology_customization WHERE id = ?", ROW_ID);
            } catch (Exception e) {
                degrade("clear", e);
            }
        }
        memory.set(null);
    }

    // ---------------------------------------------------------------------
    //  DB-backed implementations
    // ---------------------------------------------------------------------

    private TopologyOverlay loadFromDb() {
        return jdbc.query(
                "SELECT overlay, updated_at FROM topology_customization WHERE id = ?",
                rs -> {
                    if (!rs.next()) {
                        return TopologyOverlay.empty();
                    }
                    String json = rs.getString("overlay");
                    Timestamp ts = rs.getTimestamp("updated_at");
                    TopologyOverlay parsed = deserialize(json);
                    return parsed.withUpdatedAt(ts == null ? null : ts.getTime());
                },
                ROW_ID);
    }

    private void upsertToDb(TopologyOverlay overlay, long nowMillis) throws Exception {
        PGobject jsonb = new PGobject();
        jsonb.setType("jsonb");
        // Persist only the overlay payload — updated_at is column-owned.
        jsonb.setValue(mapper.writeValueAsString(overlay.withUpdatedAt(null)));
        jdbc.update(
                "INSERT INTO topology_customization (id, overlay, updated_at) VALUES (?, ?, ?) "
                        + "ON CONFLICT (id) DO UPDATE SET overlay = EXCLUDED.overlay, "
                        + "updated_at = EXCLUDED.updated_at",
                ROW_ID, jsonb, new Timestamp(nowMillis));
    }

    private TopologyOverlay deserialize(@Nullable String json) {
        if (json == null || json.isBlank()) {
            return TopologyOverlay.empty();
        }
        try {
            TopologyOverlay parsed = mapper.readValue(json, TopologyOverlay.class);
            return parsed == null ? TopologyOverlay.empty() : parsed;
        } catch (Exception e) {
            log.warn("topology overlay: stored JSON is unreadable, treating as empty: {}", e.toString());
            return TopologyOverlay.empty();
        }
    }

    /** First DB failure (e.g. relation does not exist) ⇒ permanently fall back to memory. */
    private void degrade(String op, Exception e) {
        if (dbUsable) {
            log.warn("topology overlay: control-plane DB {} failed ({}); "
                    + "falling back to in-memory store for this process", op, e.toString());
            dbUsable = false;
        }
    }
}
