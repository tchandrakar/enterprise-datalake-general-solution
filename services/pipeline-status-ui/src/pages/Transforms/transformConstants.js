// Shared vocabularies + helpers for the Transform Builder. Pure data — no design
// or redux imports — so the page, builder, and any future validation utility all
// agree on the same option lists and invariants the backend enforces.

/** Spark/Iceberg SQL types offered for a target column. */
export const COLUMN_TYPES = [
  'string',
  'bigint',
  'int',
  'double',
  'decimal(18,2)',
  'boolean',
  'date',
  'timestamp',
  'array<string>',
]

/** Aggregate functions. `null` ("none") => the column is a plain projection. */
export const AGG_OPTIONS = [
  { value: '', label: 'none' },
  { value: 'sum', label: 'sum' },
  { value: 'min', label: 'min' },
  { value: 'max', label: 'max' },
  { value: 'avg', label: 'avg' },
  { value: 'count', label: 'count' },
  { value: 'first', label: 'first' },
  { value: 'last', label: 'last' },
  { value: 'collect_set', label: 'collect_set' },
  { value: 'collect_list', label: 'collect_list' },
]

export const JOIN_TYPES = [
  { value: 'left', label: 'left' },
  { value: 'inner', label: 'inner' },
]

export const WRITE_MODES = [
  { value: 'merge', label: 'merge' },
  { value: 'append', label: 'append' },
]

/** Upstream layer a given target layer reads FROM (backend invariant). */
export const SOURCE_LAYER = { silver: 'bronze', gold: 'silver' }

/** namespace prefix required on a source table for a given target layer. */
export const sourcePrefix = layer => `${SOURCE_LAYER[layer] || 'bronze'}.`

/**
 * Build a case-insensitive, word-boundary matcher for an `alias.column` token so
 * a column counts as covered whether it appears as a bare pass-through
 * (`p.npi`), inside a function (`sum(p.amount)`), or amongst other tokens
 * (`coalesce(p.first_name, q.first_name)`). The dot is escaped; `\b` guards stop
 * `p.name` from also matching `p.namespace`.
 */
function referencesToken(expr, alias, column) {
  if (!expr) return false
  const safe = `${alias}.${column}`.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
  return new RegExp(`(^|[^\\w.])${safe}\\b`, 'i').test(expr)
}

/**
 * Client-side validation mirroring the backend invariants so we can surface
 * inline errors before POST/PUT:
 *   - sources non-empty; each source.table in the correct upstream namespace
 *   - exactly one source.primary === true
 *   - column names non-empty + unique
 *   - mergeKeys ⊆ column names
 *   - writeMode 'merge' requires ≥1 mergeKey
 *   - targetTable namespace == layer
 *   - FULL SOURCE COVERAGE (only when `sourceColumns` is supplied): every column
 *     of every source must be referenced by at least one target column's expr.
 *
 * @param {object} def              TransformDefinition under construction.
 * @param {Object.<string,string[]>} [sourceColumns]  alias -> [columnName]. When
 *        omitted (or empty) the coverage rule is SKIPPED — keeps callers that
 *        don't have the fetched schema yet backward-compatible.
 * Returns { ok, errors:[string] }.
 */
export function validateDefinition(def, sourceColumns) {
  const errors = []
  const layer = def.layer
  const prefix = sourcePrefix(layer)

  const sources = def.sources || []
  if (sources.length === 0) {
    errors.push('Add at least one source table.')
  }
  sources.forEach(s => {
    if (!s.table) {
      errors.push('Every source must have a table.')
    } else if (!s.table.startsWith(prefix)) {
      errors.push(`Source "${s.table}" must be in the ${prefix}* namespace.`)
    }
    if (!s.alias) errors.push(`Source "${s.table || '?'}" needs an alias.`)
  })

  const primaries = sources.filter(s => s.primary)
  if (primaries.length !== 1) {
    errors.push('Exactly one source must be marked primary.')
  }
  sources
    .filter(s => !s.primary)
    .forEach(s => {
      if (!s.joinExpr) {
        errors.push(`Non-primary source "${s.alias || s.table}" needs a join expression.`)
      }
    })

  const columns = def.columns || []
  if (columns.length === 0) errors.push('Add at least one target column.')
  const names = columns.map(c => c.name).filter(Boolean)
  if (names.length !== columns.length) {
    errors.push('Every column must have a name.')
  }
  const dupes = names.filter((n, i) => names.indexOf(n) !== i)
  if (dupes.length) {
    errors.push(`Duplicate column name(s): ${[...new Set(dupes)].join(', ')}.`)
  }
  columns.forEach(c => {
    if (c.name && !c.expr) errors.push(`Column "${c.name}" needs an expression.`)
  })

  const nameSet = new Set(names)
  ;(def.mergeKeys || []).forEach(k => {
    if (!nameSet.has(k)) {
      errors.push(`Merge key "${k}" is not a column name.`)
    }
  })

  if (def.writeMode === 'merge' && (def.mergeKeys || []).length === 0) {
    errors.push('Merge write mode requires at least one merge key.')
  }

  ;(def.grain || []).forEach(g => {
    if (!nameSet.has(g)) errors.push(`Grain "${g}" is not a column name.`)
  })

  if (def.targetTable && !def.targetTable.startsWith(`${layer}.`)) {
    errors.push(`Target table "${def.targetTable}" must be in the ${layer}.* namespace.`)
  }

  // FULL SOURCE-COLUMN COVERAGE: every source column must be referenced by at
  // least one target expression (pass-through, grain key, or aggregate). Skipped
  // when the source schema hasn't been fetched yet (sourceColumns absent/empty).
  if (sourceColumns && Object.keys(sourceColumns).length) {
    const exprs = columns.map(c => c.expr || '')
    Object.entries(sourceColumns).forEach(([alias, cols]) => {
      if (!alias) return
      ;(cols || []).forEach(col => {
        const covered = exprs.some(expr => referencesToken(expr, alias, col))
        if (!covered) {
          errors.push(
            `Source column "${alias}.${col}" is not mapped — every source column must be present.`
          )
        }
      })
    })
  }

  return { ok: errors.length === 0, errors }
}

/**
 * Coverage summary for the UI: given the alias->columns map and the current
 * target columns, returns { total, covered, missing:[`alias.col`] }. Reuses the
 * exact same matcher as validation so the indicator can never disagree with the
 * save gate. Returns total 0 when no source schema is loaded yet.
 */
export function coverageSummary(columns, sourceColumns) {
  const exprs = (columns || []).map(c => c.expr || '')
  const missing = []
  let total = 0
  Object.entries(sourceColumns || {}).forEach(([alias, cols]) => {
    if (!alias) return
    ;(cols || []).forEach(col => {
      total += 1
      if (!exprs.some(expr => referencesToken(expr, alias, col))) {
        missing.push(`${alias}.${col}`)
      }
    })
  })
  return { total, covered: total - missing.length, missing }
}
