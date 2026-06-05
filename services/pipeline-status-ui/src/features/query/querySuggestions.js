// Query-suggestions generator for the SQL console (Trino over the lakehouse
// catalog). PURE DATA — no design imports, no React, no RTK. Input is the live
// Iceberg catalog (whatever tables exist right now, with their columns); output
// is a grouped, ready-to-run set of Trino statements. Because everything is
// derived from the fetched catalog, the panel reflects the current tables on
// every load and refreshes when the catalog changes — nothing is hardcoded.
//
// Exports are intentionally small and side-effect-free so they are easy to
// unit-test in isolation:
//   - CATALOG: the Trino catalog name ('lakehouse').
//   - GROUPABLE_PATTERNS / NPI_PATTERNS: the column-name heuristics.
//   - qualifiedName(ns, table): safe `catalog.ns."table"` identifier.
//   - findGroupableColumns(columns): low-cardinality columns worth a GROUP BY.
//   - findNpiColumn(columns): the NPI-like join key, if any.
//   - suggestionsForTable(table): the per-table suggestion group.
//   - joinSuggestions(tables): cross-table NPI joins ("Joins" group).
//   - buildSuggestions(tables): the full list of groups the panel renders.

export const CATALOG = 'lakehouse'

// Column-name fragments that usually denote a small, enumerable domain — good
// candidates for a `GROUP BY <col>` breakdown. Matched case-insensitively as a
// substring so `provider_state`, `STATUS`, `entity_type`, `programYear`, … all
// hit. Order matters only for which single column we surface first per table.
export const GROUPABLE_PATTERNS = [
  'state',
  'status',
  'type',
  'specialty',
  'program_year',
  'programyear',
  'entity',
  'category',
  'gender',
  'credential',
  'taxonomy',
]

// Column-name fragments that denote a provider NPI — the cross-table join key.
// `npi` matches `npi`, `"NPI"`, `provider_npi`, `npi_number`, … We deliberately
// avoid over-broad keys (e.g. `id`) so joins stay meaningful.
export const NPI_PATTERNS = ['npi']

const lc = s => String(s == null ? '' : s).toLowerCase()

/** True when `name` contains any pattern fragment (case-insensitive substring). */
function matchesAny(name, patterns) {
  const n = lc(name)
  return patterns.some(p => n.includes(p))
}

/**
 * A Trino identifier for an Iceberg table: `lakehouse.<ns>."<table>"`. The table
 * part is always double-quoted so metadata tables (`orders$snapshots`) and any
 * mixed-case/reserved names are valid. The namespace is emitted bare to match
 * how the rest of the console addresses `lakehouse.gold.provider_360`.
 */
export function qualifiedName(namespace, table) {
  return `${CATALOG}.${namespace}."${table}"`
}

/** Identifier for an Iceberg metadata table, e.g. `…."orders$snapshots"`. */
function metadataName(namespace, table, suffix) {
  return `${CATALOG}.${namespace}."${table}$${suffix}"`
}

/** Quote a column for use in SELECT/GROUP BY so mixed-case names (`"NPI"`) work. */
function quoteCol(name) {
  return `"${name}"`
}

const colList = columns => (Array.isArray(columns) ? columns : [])
const colName = c => (typeof c === 'string' ? c : c?.name)

/**
 * Low-cardinality columns worth grouping on, in catalog order. Used both to
 * surface a primary GROUP BY suggestion and (potentially) secondary ones.
 */
export function findGroupableColumns(columns) {
  return colList(columns)
    .map(colName)
    .filter(Boolean)
    .filter(name => matchesAny(name, GROUPABLE_PATTERNS))
}

/** The NPI-like column on this table (first match), or undefined if none. */
export function findNpiColumn(columns) {
  return colList(columns)
    .map(colName)
    .filter(Boolean)
    .find(name => matchesAny(name, NPI_PATTERNS))
}

let _seq = 0
/** Stable-ish unique id for a suggestion (id is for React keys, not semantics). */
function makeId(kind, parts) {
  _seq += 1
  return `${kind}:${parts.filter(Boolean).join('.')}:${_seq}`
}

/**
 * Suggestions for a single table → one group keyed by `namespace.name`.
 * Always emits preview + count + snapshots; adds one GROUP BY breakdown when the
 * schema exposes an obvious enumerable column. Each item is
 * `{ id, label, description, sql, kind }`.
 */
export function suggestionsForTable(table) {
  const namespace = table?.namespace
  const name = table?.name
  if (!namespace || !name) return null

  const fq = qualifiedName(namespace, name)
  const items = [
    {
      id: makeId('preview', [namespace, name]),
      label: 'Preview rows',
      description: 'First 100 rows',
      sql: `SELECT *\nFROM ${fq}\nLIMIT 100`,
      kind: 'preview',
    },
    {
      id: makeId('count', [namespace, name]),
      label: 'Row count',
      description: 'Total row count',
      sql: `SELECT count(*) AS row_count\nFROM ${fq}`,
      kind: 'count',
    },
    {
      id: makeId('snapshots', [namespace, name]),
      label: 'Snapshots',
      description: 'Iceberg snapshot history (newest first)',
      sql: `SELECT *\nFROM ${metadataName(namespace, name, 'snapshots')}\nORDER BY committed_at DESC`,
      kind: 'snapshots',
    },
  ]

  const groupCol = findGroupableColumns(table.columns)[0]
  if (groupCol) {
    items.push({
      id: makeId('groupby', [namespace, name, groupCol]),
      label: `Breakdown by ${groupCol}`,
      description: `Top values of ${groupCol}`,
      sql: `SELECT ${quoteCol(groupCol)}, count(*) AS c\nFROM ${fq}\nGROUP BY 1\nORDER BY c DESC\nLIMIT 20`,
      kind: 'groupBy',
    })
  }

  return {
    key: `${namespace}.${name}`,
    title: `${namespace}.${name}`,
    namespace,
    name,
    kind: 'table',
    items,
  }
}

/**
 * Cross-table NPI joins → a single "Joins" group. For every pair of tables that
 * both expose an NPI-like column we emit an inner join on that key with a small
 * LIMIT. Pairs are unordered (a⋈b only, not b⋈a). Returns null when fewer than
 * two NPI-bearing tables exist (silver/gold often empty → no joins, gracefully).
 */
export function joinSuggestions(tables) {
  const withNpi = (Array.isArray(tables) ? tables : [])
    .map(t => ({ table: t, npi: findNpiColumn(t?.columns) }))
    .filter(x => x.table?.namespace && x.table?.name && x.npi)

  const items = []
  for (let i = 0; i < withNpi.length; i += 1) {
    for (let j = i + 1; j < withNpi.length; j += 1) {
      const a = withNpi[i]
      const b = withNpi[j]
      const aFq = qualifiedName(a.table.namespace, a.table.name)
      const bFq = qualifiedName(b.table.namespace, b.table.name)
      const aLabel = `${a.table.namespace}.${a.table.name}`
      const bLabel = `${b.table.namespace}.${b.table.name}`
      items.push({
        id: makeId('join', [aLabel, bLabel]),
        label: `${a.table.name} ⋈ ${b.table.name} on NPI`,
        description: `Join ${aLabel} to ${bLabel} on ${a.npi} = ${b.npi}`,
        sql:
          `SELECT *\n` +
          `FROM ${aFq} a\n` +
          `JOIN ${bFq} b\n` +
          `  ON a.${quoteCol(a.npi)} = b.${quoteCol(b.npi)}\n` +
          `LIMIT 100`,
        kind: 'join',
      })
    }
  }

  if (!items.length) return null
  return { key: '__joins__', title: 'Joins', kind: 'joins', items }
}

/**
 * The full set of suggestion groups for the panel: one group per live table
 * (in catalog order) plus a trailing "Joins" group when applicable. Pure: same
 * input → same groups (ids aside). Tables missing namespace/name are skipped.
 */
export function buildSuggestions(tables) {
  const list = Array.isArray(tables) ? tables : []
  const groups = list.map(suggestionsForTable).filter(Boolean)
  const joins = joinSuggestions(list)
  if (joins) groups.push(joins)
  return groups
}
