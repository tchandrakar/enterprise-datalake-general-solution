package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.config.IcebergProps;
import com.hilabs.lakehouse.control.exception.UpstreamException;
import com.hilabs.lakehouse.control.model.CatalogInfo;
import com.hilabs.lakehouse.control.model.SchemaHistoryEntry;
import com.hilabs.lakehouse.control.model.SnapshotEntry;
import com.hilabs.lakehouse.control.model.TableSummary;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.iceberg.HistoryEntry;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Read-only Iceberg catalog browse: namespaces, tables, schema, partitions,
 * snapshots, schema history.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class IcebergService {

    private final Catalog catalog;
    private final SupportsNamespaces namespaces;
    private final IcebergProps props;

    // ----------------- catalog level -----------------

    public List<String> listNamespaces() {
        try {
            return namespaces.listNamespaces().stream()
                    .map(this::nsToString)
                    .toList();
        } catch (Exception e) {
            throw new UpstreamException("iceberg", "list namespaces failed: " + e.getMessage(), e);
        }
    }

    public CatalogInfo catalogInfo() {
        List<String> ns = listNamespaces();
        int total = 0;
        for (String n : ns) {
            try {
                total += catalog.listTables(Namespace.of(n.split("\\."))).size();
            } catch (Exception ignored) {}
        }
        String urlRedacted = props.getCatalog().getJdbc().getUrl();
        return new CatalogInfo(
                props.getCatalog().getName(),
                "jdbc",
                props.getCatalog().getWarehouse(),
                ns,
                total,
                icebergVersionSafe(),
                urlRedacted
        );
    }

    /**
     * Reads {@code IcebergBuild.fullVersion()} reflectively — the class has
     * been present since 1.0.0 but signatures move between major versions, so
     * we fall back to "unknown" rather than fail the catalog-info endpoint.
     */
    private static String icebergVersionSafe() {
        try {
            return (String) Class.forName("org.apache.iceberg.IcebergBuild")
                    .getMethod("fullVersion")
                    .invoke(null);
        } catch (Throwable t) {
            return "unknown";
        }
    }

    // ----------------- table list -----------------

    /**
     * @param layer optional bronze | silver | gold; if blank, returns every namespace
     */
    public List<TableSummary> listTables(String layer) {
        List<TableSummary> result = new ArrayList<>();
        List<String> nsList = listNamespaces();
        for (String n : nsList) {
            if (layer != null && !layer.isBlank() && !n.equalsIgnoreCase(layer)) continue;
            try {
                for (TableIdentifier id : catalog.listTables(Namespace.of(n.split("\\.")))) {
                    result.add(headerOnly(n, id.name()));
                }
            } catch (Exception e) {
                log.warn("Failed listing tables in namespace {}: {}", n, e.toString());
            }
        }
        return result;
    }

    public TableSummary describeTable(String namespace, String name) {
        Table t = loadTable(namespace, name);
        return toSummary(namespace, name, t);
    }

    private TableSummary headerOnly(String namespace, String name) {
        try {
            Table t = catalog.loadTable(TableIdentifier.of(Namespace.of(namespace.split("\\.")), name));
            return toSummary(namespace, name, t);
        } catch (Exception e) {
            log.warn("Failed to load table {}.{}: {}", namespace, name, e.toString());
            return new TableSummary(namespace, name, null, null, List.of(),
                    List.of(), null, null, null, null, null, Map.of());
        }
    }

    private TableSummary toSummary(String namespace, String name, Table t) {
        List<TableSummary.ColumnInfo> cols = new ArrayList<>();
        Schema schema = t.schema();
        for (Types.NestedField f : schema.columns()) {
            cols.add(new TableSummary.ColumnInfo(
                    f.fieldId(), f.name(), f.type().toString(), f.isRequired(), f.doc()
            ));
        }
        List<String> partitionFields = t.spec().fields().stream()
                .map(pf -> pf.name() + " (" + pf.transform().toString() + ")")
                .toList();

        Long snapshotId = t.currentSnapshot() == null ? null : t.currentSnapshot().snapshotId();
        Instant lastUpdated = t.currentSnapshot() == null ? null
                : Instant.ofEpochMilli(t.currentSnapshot().timestampMillis());

        Long rowCount = null;
        Long fileCount = null;
        Long totalBytes = null;
        if (t.currentSnapshot() != null) {
            Map<String, String> summary = t.currentSnapshot().summary();
            rowCount = parseLong(summary.get(SnapshotSummary.TOTAL_RECORDS_PROP));
            fileCount = parseLong(summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP));
            totalBytes = parseLong(summary.get(SnapshotSummary.TOTAL_FILE_SIZE_PROP));
        }

        String formatVersion = t.properties().getOrDefault("format-version", "2");
        String format = "2".equals(formatVersion) ? "MoR (v2)" : "CoW (v1)";

        return new TableSummary(
                namespace, name, t.location(),
                format,
                cols, partitionFields,
                snapshotId, lastUpdated,
                rowCount, fileCount, totalBytes,
                t.properties()
        );
    }

    // ----------------- snapshots -----------------

    public List<SnapshotEntry> listSnapshots(String namespace, String name) {
        Table t = loadTable(namespace, name);
        List<SnapshotEntry> entries = new ArrayList<>();
        for (Snapshot s : t.snapshots()) {
            entries.add(toSnapshotEntry(s));
        }
        entries.sort(Comparator.comparing(SnapshotEntry::committedAt).reversed());
        return entries;
    }

    public SnapshotEntry getSnapshot(String namespace, String name, long snapshotId) {
        Table t = loadTable(namespace, name);
        Snapshot s = t.snapshot(snapshotId);
        if (s == null) throw new com.hilabs.lakehouse.control.exception.NotFoundException(
                "snapshot " + snapshotId + " not found on " + namespace + "." + name);
        return toSnapshotEntry(s);
    }

    public List<SchemaHistoryEntry> schemaHistory(String namespace, String name) {
        Table t = loadTable(namespace, name);
        List<SchemaHistoryEntry> entries = new ArrayList<>();
        int currentSchemaId = t.schema().schemaId();
        for (Map.Entry<Integer, Schema> e : t.schemas().entrySet()) {
            List<TableSummary.ColumnInfo> cols = new ArrayList<>();
            for (Types.NestedField f : e.getValue().columns()) {
                cols.add(new TableSummary.ColumnInfo(
                        f.fieldId(), f.name(), f.type().toString(), f.isRequired(), f.doc()));
            }
            List<String> idFields = e.getValue().identifierFieldNames().stream().toList();
            entries.add(new SchemaHistoryEntry(e.getKey(), e.getKey() == currentSchemaId, cols, idFields));
        }
        entries.sort(Comparator.comparing(SchemaHistoryEntry::schemaId));
        return entries;
    }

    /**
     * Convenience for /pipeline/nodes/{id}/batches — we mine the snapshot
     * history of the underlying table for that streaming node.
     */
    public List<HistoryEntry> rawHistory(String namespace, String name) {
        return loadTable(namespace, name).history();
    }

    // ----------------- helpers -----------------

    private Table loadTable(String namespace, String name) {
        try {
            return catalog.loadTable(TableIdentifier.of(Namespace.of(namespace.split("\\.")), name));
        } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
            throw e;
        } catch (Exception e) {
            throw new UpstreamException("iceberg",
                    "load table " + namespace + "." + name + " failed: " + e.getMessage(), e);
        }
    }

    private SnapshotEntry toSnapshotEntry(Snapshot s) {
        Map<String, String> summary = s.summary() == null ? Map.of() : s.summary();
        Map<String, String> snapSummary = new HashMap<>(summary);

        return new SnapshotEntry(
                s.snapshotId(),
                s.parentId(),
                Instant.ofEpochMilli(s.timestampMillis()),
                s.operation(),
                parseLong(summary.get(SnapshotSummary.ADDED_RECORDS_PROP)),
                parseLong(summary.get(SnapshotSummary.DELETED_RECORDS_PROP)),
                parseLong(summary.get(SnapshotSummary.TOTAL_RECORDS_PROP)),
                parseLong(summary.get(SnapshotSummary.ADDED_FILES_PROP)),
                parseLong(summary.get(SnapshotSummary.DELETED_FILES_PROP)),
                parseLong(summary.get(SnapshotSummary.TOTAL_DATA_FILES_PROP)),
                snapSummary
        );
    }

    private static Long parseLong(String s) {
        if (s == null) return null;
        try { return Long.parseLong(s); } catch (NumberFormatException e) { return null; }
    }

    private String nsToString(Namespace ns) {
        return String.join(".", ns.levels());
    }
}
