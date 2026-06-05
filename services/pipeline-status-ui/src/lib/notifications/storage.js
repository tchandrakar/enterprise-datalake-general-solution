// Tiny, defensive localStorage wrapper for notification preferences.
//
// All access is try/caught: private-mode Safari, disabled storage, or corrupt
// JSON must never break the app — we just fall back to defaults. The slice owns
// the schema; this module only persists/loads the two keys it cares about.

export const STORAGE_KEYS = {
  PREFS: 'datalake.notifications.prefs',
  MUTED: 'datalake.notifications.muted',
  // read-state for the notification center — array of dedupeKeys the user has
  // dismissed/read. Persisted so unread counts survive a reload.
  READ_IDS: 'datalake.notifications.readIds',
}

export function loadJson(key, fallback) {
  try {
    const raw = window.localStorage.getItem(key)
    if (raw === null || raw === undefined) return fallback
    return JSON.parse(raw)
  } catch {
    return fallback
  }
}

export function saveJson(key, value) {
  try {
    window.localStorage.setItem(key, JSON.stringify(value))
  } catch {
    // best-effort — ignore quota / disabled-storage failures
  }
}

export function loadBool(key, fallback) {
  const v = loadJson(key, fallback)
  return typeof v === 'boolean' ? v : fallback
}
