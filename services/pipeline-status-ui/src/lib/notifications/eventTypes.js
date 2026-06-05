// Single source of truth for the notification event-type catalog.
//
// Every logical event type the control-plane /api/v1/events feed can emit is
// described here once: a stable key (matches EventDto.type on the backend), a
// human label + description for the Settings matrix, a notistack toast variant,
// and whether it is opted-in by default.
//
// Defaults follow the task brief: errors / DLQ are ON; routine gold commits are
// OFF (they're high-volume and get collapsed anyway). Bronze/silver commits are
// off by default too (chatty); maintenance, schema drift, replay and job
// lifecycle default on because they're rare and operationally interesting.

/** notistack variants we use; mirrors SnackbarProvider's registered Components. */
export const TOAST_VARIANT = {
  SUCCESS: 'success',
  INFO: 'info',
  WARNING: 'warning',
  ERROR: 'error',
}

/**
 * Ordered catalog. `key` must equal the backend EventDto.type string.
 * `collapse` flags the high-volume gold-commit stream that the middleware
 * coalesces into a single native notification per burst.
 */
export const EVENT_TYPES = [
  {
    key: 'bronze_commit',
    label: 'Bronze commits',
    description: 'Raw CoW append batches landed in the Bronze layer.',
    variant: TOAST_VARIANT.SUCCESS,
    defaultEnabled: false,
  },
  {
    key: 'silver_commit',
    label: 'Silver commits',
    description: 'FHIR-normalized MERGE batches committed to a Silver table.',
    variant: TOAST_VARIANT.SUCCESS,
    defaultEnabled: false,
  },
  {
    key: 'gold_commit',
    label: 'Gold commits',
    description:
      'Denormalized mart refreshes. High-volume — collapsed per burst.',
    variant: TOAST_VARIANT.SUCCESS,
    defaultEnabled: false,
    collapse: true,
  },
  {
    key: 'maintenance',
    label: 'Maintenance',
    description: 'Compaction, snapshot expiry, orphan-file cleanup.',
    variant: TOAST_VARIANT.INFO,
    defaultEnabled: true,
  },
  {
    key: 'schema_evolution',
    label: 'Schema evolution',
    description: 'Detected DDL drift (add / drop / type change) on a table.',
    variant: TOAST_VARIANT.WARNING,
    defaultEnabled: true,
  },
  {
    key: 'dlq',
    label: 'Dead-letter (DLQ)',
    description: 'Records rejected by FHIR / US Core validation.',
    variant: TOAST_VARIANT.WARNING,
    defaultEnabled: true,
  },
  {
    key: 'replay',
    label: 'Replays',
    description: 'Operator-triggered re-ingestion of a dataset.',
    variant: TOAST_VARIANT.INFO,
    defaultEnabled: true,
  },
  {
    key: 'job_lifecycle',
    label: 'Job lifecycle',
    description: 'Start / stop / restart actions against a streaming job.',
    variant: TOAST_VARIANT.INFO,
    defaultEnabled: true,
  },
  {
    key: 'error',
    label: 'Errors',
    description: 'Failed batches, crashes and FATAL events.',
    variant: TOAST_VARIANT.ERROR,
    defaultEnabled: true,
  },
]

/** Set of valid keys, for fast membership checks / migration of stale prefs. */
export const EVENT_TYPE_KEYS = EVENT_TYPES.map(t => t.key)

/** Lookup table key → descriptor. */
export const EVENT_TYPE_BY_KEY = EVENT_TYPES.reduce((acc, t) => {
  acc[t.key] = t
  return acc
}, {})

/** Default per-type opt-in map, e.g. { bronze_commit: false, error: true, ... }. */
export function defaultPrefs() {
  return EVENT_TYPES.reduce((acc, t) => {
    acc[t.key] = t.defaultEnabled
    return acc
  }, {})
}

/** notistack variant for a given type key (falls back to info). */
export function variantForType(type) {
  return EVENT_TYPE_BY_KEY[type]?.variant || TOAST_VARIANT.INFO
}

/**
 * Category presentation map. EventDto.category is server-derived
 * (error|success|warning|info) and is the axis the notification center groups
 * and colours by. `color` is the accent/icon colour; `icon` is a semantic name
 * already registered in components/ui Icon (success/warning/error/circle).
 * Pure data — no UI import here.
 */
export const categoryMeta = {
  error: { color: '#BE244F', icon: 'error' },
  success: { color: '#8BC633', icon: 'success' },
  warning: { color: '#ED8A12', icon: 'warning' },
  info: { color: '#2A6AF1', icon: 'circle' },
}

/** Category descriptor (falls back to info) for a given category string. */
export function metaForCategory(category) {
  return categoryMeta[category] || categoryMeta.info
}

/** notistack variant for a category (error|success|warning|info → variant). */
export function variantForCategory(category) {
  switch (category) {
    case 'error':
      return TOAST_VARIANT.ERROR
    case 'success':
      return TOAST_VARIANT.SUCCESS
    case 'warning':
      return TOAST_VARIANT.WARNING
    case 'info':
      return TOAST_VARIANT.INFO
    default:
      return null
  }
}
