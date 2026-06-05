package com.hilabs.lakehouse.control.service;

import com.hilabs.lakehouse.control.exception.BadRequestException;
import com.hilabs.lakehouse.control.model.TableSummary;
import com.hilabs.lakehouse.control.model.TransformDefinition;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Business layer for no-code transform definitions. Validates the layer rules
 * (silver reads bronze, gold reads silver), normalizes nulls, then delegates
 * persistence to {@link TransformDefinitionRepository}. Validation is
 * STRUCTURAL only — semantic checks (column/table existence, type-correctness)
 * are deferred to the Spark engine's EXPLAIN, not done here.
 */
@Slf4j
@Service
public class TransformDefinitionService {

    static final String SILVER = "silver";
    static final String GOLD = "gold";
    private static final String WRITE_MODE_MERGE = "merge";
    private static final String WRITE_MODE_APPEND = "append";

    private final TransformDefinitionRepository repository;
    private final IcebergService icebergService;

    /**
     * When true (default), {@link #validate(TransformDefinition)} enforces FULL
     * source-column coverage: every column of every source table must be
     * referenced by at least one output column's {@code expr}. Flip to false via
     * {@code TRANSFORM_COVERAGE_ENFORCED=false} to disable the rule entirely.
     */
    private final boolean coverageEnforced;

    public TransformDefinitionService(
            TransformDefinitionRepository repository,
            IcebergService icebergService,
            @Value("${TRANSFORM_COVERAGE_ENFORCED:true}") boolean coverageEnforced) {
        this.repository = repository;
        this.icebergService = icebergService;
        this.coverageEnforced = coverageEnforced;
    }

    /** All definitions (optionally filtered by layer). */
    public List<TransformDefinition> list(@Nullable String layer) {
        return repository.list(layer);
    }

    /** Enabled-only definitions (optionally filtered by layer) — for the Spark engine. */
    public List<TransformDefinition> listEnabled(@Nullable String layer) {
        return repository.listEnabled(layer);
    }

    /** A single definition by id, or 400 when it doesn't exist. */
    public TransformDefinition get(String id) {
        return repository.get(id).orElseThrow(
                () -> new BadRequestException("no transform definition with id '" + id + "'"));
    }

    /** Validate + normalize, then upsert. Returns the stored definition (stamped). */
    public TransformDefinition create(TransformDefinition definition) {
        return save(definition);
    }

    /** Force the id from the path, then validate + normalize + upsert. */
    public TransformDefinition update(String id, TransformDefinition definition) {
        if (definition == null) {
            throw new BadRequestException("request body is required");
        }
        return save(definition.withId(id));
    }

    /** Delete a definition by id. */
    public void delete(String id) {
        repository.delete(id);
        log.info("transform definition deleted: id={}", id);
    }

    // ---------------------------------------------------------------------

    private TransformDefinition save(TransformDefinition definition) {
        TransformDefinition normalized = normalize(definition);
        validate(normalized);
        TransformDefinition saved = repository.upsert(normalized);
        log.info("transform definition saved: id={} layer={} target={} sources={} columns={} writeMode={}",
                saved.id(), saved.layer(), saved.targetTable(),
                saved.sources().size(), saved.columns().size(), saved.writeMode());
        return saved;
    }

    /** Replace null collections with empty ones and default writeMode so downstream code is null-safe. */
    private static TransformDefinition normalize(TransformDefinition d) {
        if (d == null) {
            throw new BadRequestException("request body is required");
        }
        return new TransformDefinition(
                d.id(),
                d.layer(),
                d.targetTable(),
                d.sources() == null ? List.of() : d.sources(),
                d.grain() == null ? List.of() : d.grain(),
                d.columns() == null ? List.of() : d.columns(),
                d.mergeKeys() == null ? List.of() : d.mergeKeys(),
                d.writeMode() == null || d.writeMode().isBlank() ? WRITE_MODE_MERGE : d.writeMode(),
                d.filter(),
                d.enabled() == null ? Boolean.TRUE : d.enabled(),
                null);
    }

    /** Structural validation — surfaces a 400 (vs. persisting a broken definition). */
    private void validate(TransformDefinition d) {
        if (isBlank(d.id())) {
            throw new BadRequestException("id is required");
        }

        // (a) layer must be silver | gold
        String layer = d.layer();
        if (!SILVER.equals(layer) && !GOLD.equals(layer)) {
            throw new BadRequestException("layer must be 'silver' or 'gold' (got '" + layer + "')");
        }

        // (b) targetTable namespace must equal layer
        if (isBlank(d.targetTable()) || !d.targetTable().startsWith(layer + ".")) {
            throw new BadRequestException(
                    "targetTable must be in the '" + layer + ".' namespace (got '" + d.targetTable() + "')");
        }

        // (c) LAYER RULE: source namespaces — silver reads bronze, gold reads silver
        String requiredSourceNs = SILVER.equals(layer) ? "bronze" : SILVER;
        if (d.sources().isEmpty()) {
            throw new BadRequestException("at least one source is required");
        }
        for (TransformDefinition.Source s : d.sources()) {
            if (s == null || isBlank(s.table())) {
                throw new BadRequestException("each source requires a non-blank table");
            }
            if (!s.table().startsWith(requiredSourceNs + ".")) {
                throw new BadRequestException(
                        layer + " transforms may only read from '" + requiredSourceNs + ".*' sources (got '"
                                + s.table() + "')");
            }
        }

        // (d) exactly/at least one primary source
        long primaries = d.sources().stream()
                .filter(s -> Boolean.TRUE.equals(s.primary()))
                .count();
        if (primaries < 1) {
            throw new BadRequestException("exactly one source must be marked primary=true");
        }
        if (primaries > 1) {
            throw new BadRequestException("only one source may be marked primary=true (got " + primaries + ")");
        }

        // (e) columns non-empty and mergeKeys ⊆ column names
        if (d.columns().isEmpty()) {
            throw new BadRequestException("at least one column is required");
        }
        Set<String> columnNames = new HashSet<>();
        for (TransformDefinition.Column c : d.columns()) {
            if (c == null || isBlank(c.name())) {
                throw new BadRequestException("each column requires a non-blank name");
            }
            columnNames.add(c.name());
        }
        for (String key : d.mergeKeys()) {
            if (!columnNames.contains(key)) {
                throw new BadRequestException(
                        "mergeKey '" + key + "' is not one of the defined columns");
            }
        }

        // (f) writeMode in {merge, append}; merge requires mergeKeys
        String writeMode = d.writeMode();
        if (!WRITE_MODE_MERGE.equals(writeMode) && !WRITE_MODE_APPEND.equals(writeMode)) {
            throw new BadRequestException("writeMode must be 'merge' or 'append' (got '" + writeMode + "')");
        }
        if (WRITE_MODE_MERGE.equals(writeMode) && d.mergeKeys().isEmpty()) {
            throw new BadRequestException("writeMode 'merge' requires at least one mergeKey");
        }

        // (g) FULL SOURCE-COLUMN COVERAGE: every column of every source table must be
        //     referenced (as alias.column) by at least one output column's expr.
        validateSourceColumnCoverage(d);
    }

    /**
     * Enforces that a definition projects EVERY column of each source table. For each
     * source {@code (alias a, table '<ns>.<tbl>')} we enumerate the table's column names
     * server-side via {@link IcebergService#describeTable(String, String)} and require that
     * the token {@code a.column} appears (case-insensitive, word-boundary) in at least one
     * output column's {@code expr} — so a pass-through ({@code a.c}), a grain key ({@code a.c})
     * and an aggregate ({@code sum(a.c)}) all count as covering {@code a.c}.
     *
     * <p>GRACEFUL: a source table that does not yet exist / cannot be described (e.g. a gold
     * definition that forward-references a silver table not built yet) is skipped with a
     * warning rather than hard-failing, so forward-referencing definitions still save. The
     * whole rule can be disabled with {@code TRANSFORM_COVERAGE_ENFORCED=false}.
     */
    private void validateSourceColumnCoverage(TransformDefinition d) {
        if (!coverageEnforced) {
            log.debug("source-column coverage check disabled (TRANSFORM_COVERAGE_ENFORCED=false): id={}", d.id());
            return;
        }

        // Pre-compute the lower-cased haystack of every output column expression.
        List<String> exprs = d.columns().stream()
                .map(TransformDefinition.Column::expr)
                .filter(e -> e != null && !e.isBlank())
                .map(e -> e.toLowerCase())
                .toList();

        // Uncovered columns across all sources, preserving alias.column form and order.
        Set<String> uncovered = new LinkedHashSet<>();

        for (TransformDefinition.Source s : d.sources()) {
            String alias = s.alias();
            if (alias == null || alias.isBlank()) {
                throw new BadRequestException(
                        "source '" + s.table() + "' requires an alias for column-coverage validation");
            }

            List<String> sourceColumns = describeSourceColumns(d.id(), s.table());
            if (sourceColumns == null) {
                continue; // table not describable yet — skip gracefully (already logged).
            }

            for (String col : sourceColumns) {
                if (!isReferenced(alias, col, exprs)) {
                    uncovered.add(alias + "." + col);
                }
            }
        }

        if (!uncovered.isEmpty()) {
            throw new BadRequestException(
                    "Transform '" + d.id() + "': source columns not covered: "
                            + String.join(", ", uncovered)
                            + " (every source column must be present)");
        }
    }

    /**
     * Enumerate a source table's column names via the Iceberg catalog, splitting
     * {@code '<ns>.<tbl>'} on the first dot. Returns {@code null} (caller skips) when the
     * table is missing or otherwise cannot be described — coverage is best-effort.
     */
    @Nullable
    private List<String> describeSourceColumns(String defId, String table) {
        int dot = table.indexOf('.');
        if (dot <= 0 || dot == table.length() - 1) {
            // Layer-rule (c) already guarantees a '<ns>.*' shape; treat anything else as undescribable.
            log.warn("transform '{}': source table '{}' is not '<ns>.<tbl>' — skipping coverage", defId, table);
            return null;
        }
        String namespace = table.substring(0, dot);
        String name = table.substring(dot + 1);
        try {
            TableSummary summary = icebergService.describeTable(namespace, name);
            List<String> names = new ArrayList<>();
            if (summary.columns() != null) {
                for (TableSummary.ColumnInfo c : summary.columns()) {
                    if (c.name() != null && !c.name().isBlank()) {
                        names.add(c.name());
                    }
                }
            }
            return names;
        } catch (RuntimeException e) {
            // NoSuchTableException / UpstreamException (table not built yet, catalog hiccup, …):
            // skip coverage for this source rather than blocking the save.
            log.warn("transform '{}': source table '{}' not describable ({}) — skipping coverage for it",
                    defId, table, e.getMessage());
            return null;
        }
    }

    /**
     * True when {@code alias.column} appears as a whole token in any expression. Uses a
     * word-boundary regex on the dotted reference so {@code sum(a.c)}, {@code a.c} and
     * {@code max(a.c)} all match, but {@code a.column2} does not satisfy {@code a.column}.
     */
    private static boolean isReferenced(String alias, String column, List<String> lowerExprs) {
        String token = (alias + "." + column).toLowerCase();
        Pattern p = Pattern.compile("(?<![\\w.])" + Pattern.quote(token) + "(?![\\w.])");
        for (String expr : lowerExprs) {
            if (p.matcher(expr).find()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }
}
