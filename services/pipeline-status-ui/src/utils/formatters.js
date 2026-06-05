// Small formatting helpers used across pages, the DAG, and drilldown drawer.

/** Convert bytes → human-readable (KB / MB / GB / TB). */
export function formatBytes(bytes, decimals = 2) {
  if (bytes === null || bytes === undefined || Number.isNaN(bytes)) return '—'
  if (bytes === 0) return '0 B'
  const k = 1024
  const dm = decimals < 0 ? 0 : decimals
  const sizes = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
  const i = Math.floor(Math.log(Math.abs(bytes)) / Math.log(k))
  return `${parseFloat((bytes / k ** i).toFixed(dm))} ${sizes[i]}`
}

/** Numeric formatter using en-US grouping; falls back to '—'. */
export function formatNumber(value) {
  if (value === null || value === undefined || Number.isNaN(value)) return '—'
  return new Intl.NumberFormat('en-US').format(value)
}

/** Render Kafka consumer lag (in seconds) as a compact string. */
export function formatLagSeconds(seconds) {
  if (seconds === null || seconds === undefined || Number.isNaN(seconds))
    return '—'
  const s = Math.max(0, Math.round(Number(seconds)))
  if (s < 60) return `${s}s`
  if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`
  if (s < 86400) {
    const h = Math.floor(s / 3600)
    const m = Math.floor((s % 3600) / 60)
    return `${h}h ${m}m`
  }
  const d = Math.floor(s / 86400)
  const h = Math.floor((s % 86400) / 3600)
  return `${d}d ${h}h`
}

/** ISO timestamp → "12s ago", "3m ago", etc. */
export function formatRelativeTime(input) {
  if (!input) return '—'
  const then = typeof input === 'number' ? input : Date.parse(input)
  if (Number.isNaN(then)) return '—'
  const diff = Math.max(0, Math.floor((Date.now() - then) / 1000))
  if (diff < 5) return 'just now'
  if (diff < 60) return `${diff}s ago`
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`
  return `${Math.floor(diff / 86400)}d ago`
}

/**
 * Render a Kafka message value (or any cell that may hold an object) as text.
 * The peek endpoint decodes JSON payloads into objects, so a raw React/DataGrid
 * render would print "[object Object]". Compact-stringify objects; pass strings
 * through; blank for null/undefined.
 */
export function formatJson(value) {
  if (value === null || value === undefined) return ''
  if (typeof value === 'string') return value
  if (typeof value !== 'object') return String(value)
  try {
    return JSON.stringify(value)
  } catch {
    return String(value)
  }
}

/** Short hash printer for Iceberg snapshot ids etc. */
export function shortenId(id, head = 6, tail = 4) {
  if (!id) return '—'
  const s = String(id)
  if (s.length <= head + tail + 1) return s
  return `${s.slice(0, head)}…${s.slice(-tail)}`
}

/** Throughput: rows/sec → "12.3k rows/s" */
export function formatThroughput(rowsPerSec) {
  if (
    rowsPerSec === null ||
    rowsPerSec === undefined ||
    Number.isNaN(rowsPerSec)
  )
    return '—'
  const v = Number(rowsPerSec)
  if (v < 1000) return `${v.toFixed(1)} rows/s`
  if (v < 1e6) return `${(v / 1000).toFixed(1)}k rows/s`
  return `${(v / 1e6).toFixed(2)}M rows/s`
}
