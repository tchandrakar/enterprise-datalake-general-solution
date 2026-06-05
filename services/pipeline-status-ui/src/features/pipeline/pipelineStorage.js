// Pipeline "Customize DAG" — browser-local persistence (layout & view controls).
//
// Per the feature split: layout/view tweaks (node positions, layout direction,
// layer/status filters, saved views) live in *localStorage* (per-browser,
// survives refresh). The topology *overlay* (added/removed/renamed nodes+edges)
// is server-persisted via RTK Query and handled elsewhere.
//
// This is a pure data module — it imports no design system. localStorage access
// is wrapped so the page never crashes when storage is unavailable (private
// mode, quota, SSR), degrading to in-memory for the session.

const KEYS = {
  POSITIONS: 'pda.pipeline.positions.v1', // { [nodeId]: {x,y} }
  PREFS: 'pda.pipeline.prefs.v1', // { rankdir, hiddenLayers[], statusFilter[] }
  VIEWS: 'pda.pipeline.savedViews.v1', // [{ id, name, createdAt, positions, prefs }]
}

// Session fallback used when localStorage throws (kept module-local).
const fallback = new Map()

function readRaw(key) {
  try {
    const v = window.localStorage.getItem(key)
    return v == null ? (fallback.get(key) ?? null) : v
  } catch {
    return fallback.get(key) ?? null
  }
}

function writeRaw(key, value) {
  fallback.set(key, value)
  try {
    window.localStorage.setItem(key, value)
  } catch {
    // keep the session fallback; nothing else to do
  }
}

function readJson(key, dflt) {
  const raw = readRaw(key)
  if (!raw) return dflt
  try {
    const parsed = JSON.parse(raw)
    return parsed == null ? dflt : parsed
  } catch {
    return dflt
  }
}

function writeJson(key, value) {
  writeRaw(key, JSON.stringify(value))
}

// ---------------------------------------------------------------------------
// Node positions — { [nodeId]: {x, y} }. Empty object means "auto-layout all".
// ---------------------------------------------------------------------------

export function loadPositions() {
  const obj = readJson(KEYS.POSITIONS, {})
  return obj && typeof obj === 'object' ? obj : {}
}

export function savePositions(positions) {
  writeJson(KEYS.POSITIONS, positions || {})
}

export function clearPositions() {
  savePositions({})
}

// ---------------------------------------------------------------------------
// View preferences — layout direction + layer/status filters.
// ---------------------------------------------------------------------------

export const DEFAULT_PREFS = {
  rankdir: 'LR', // 'LR' (left→right) | 'TB' (top→bottom)
  hiddenLayers: [], // layer-group keys hidden from view
  statusFilter: [], // empty = all statuses; otherwise allow-list of token keys
}

export function loadPrefs() {
  const p = readJson(KEYS.PREFS, null)
  if (!p || typeof p !== 'object') return { ...DEFAULT_PREFS }
  return {
    rankdir: p.rankdir === 'TB' ? 'TB' : 'LR',
    hiddenLayers: Array.isArray(p.hiddenLayers) ? p.hiddenLayers : [],
    statusFilter: Array.isArray(p.statusFilter) ? p.statusFilter : [],
  }
}

export function savePrefs(prefs) {
  writeJson(KEYS.PREFS, { ...DEFAULT_PREFS, ...(prefs || {}) })
}

// ---------------------------------------------------------------------------
// Saved views — named snapshots of {positions, prefs}. Apply restores both.
// ---------------------------------------------------------------------------

export function loadSavedViews() {
  const arr = readJson(KEYS.VIEWS, [])
  return Array.isArray(arr) ? arr : []
}

function persistViews(views) {
  writeJson(KEYS.VIEWS, views)
}

/** Save (or overwrite by name) a view capturing the current positions + prefs. */
export function saveView(name, positions, prefs) {
  const trimmed = (name || '').trim()
  if (!trimmed) return loadSavedViews()
  const views = loadSavedViews()
  const entry = {
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`,
    name: trimmed,
    createdAt: new Date().toISOString(),
    positions: positions || {},
    prefs: { ...DEFAULT_PREFS, ...(prefs || {}) },
  }
  const without = views.filter(
    v => (v.name || '').toLowerCase() !== trimmed.toLowerCase()
  )
  const next = [...without, entry]
  persistViews(next)
  return next
}

export function deleteView(id) {
  const next = loadSavedViews().filter(v => v.id !== id)
  persistViews(next)
  return next
}

export function findView(id) {
  return loadSavedViews().find(v => v.id === id) || null
}

export const STORAGE_KEYS = KEYS
