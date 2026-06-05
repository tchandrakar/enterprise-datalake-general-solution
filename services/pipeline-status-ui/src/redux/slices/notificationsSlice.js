import { createSlice } from '@reduxjs/toolkit'

import {
  defaultPrefs,
  EVENT_TYPE_KEYS,
} from '../../lib/notifications/eventTypes'
import {
  loadBool,
  loadJson,
  saveJson,
  STORAGE_KEYS,
} from '../../lib/notifications/storage'

// Cap on retained seen-ids. The middleware diffs incoming event ids against this
// set to decide what's new; we keep it bounded so it can't grow without limit
// across a long-lived session. 2000 comfortably covers several minutes of the
// 2s poll window even under heavy commit volume.
const MAX_SEEN_IDS = 2000

// Cap on persisted read-state keys. Same rationale as MAX_SEEN_IDS: keep the
// localStorage list bounded across a long-lived session.
const MAX_READ_IDS = 2000

// In-memory cap on the notification-center feed. The center is a transient view
// of recent activity (read-state persists, the list itself does not), so we keep
// a bounded newest-first ring rather than the full history.
const MAX_ITEMS = 500

/** Stable read-state key for an event: explicit dedupeKey, else its id. */
function keyOf(event) {
  return event?.dedupeKey || event?.id
}

/** Merge persisted prefs over defaults, dropping any stale/unknown keys. */
function hydratePrefs() {
  const stored = loadJson(STORAGE_KEYS.PREFS, null)
  const base = defaultPrefs()
  if (!stored || typeof stored !== 'object') return base
  EVENT_TYPE_KEYS.forEach(key => {
    if (typeof stored[key] === 'boolean') base[key] = stored[key]
  })
  return base
}

function readPermission() {
  if (
    typeof window === 'undefined' ||
    typeof window.Notification === 'undefined'
  ) {
    return 'unsupported'
  }
  return window.Notification.permission // 'default' | 'granted' | 'denied'
}

const initialState = {
  // per-event-type opt-in matrix (persisted)
  prefs: hydratePrefs(),
  // global mute — suppresses native notifications even when permission granted (persisted)
  muted: loadBool(STORAGE_KEYS.MUTED, false),
  // mirror of Notification.permission for reactive UI: 'unsupported'|'default'|'granted'|'denied'
  permission: readPermission(),
  // ids the middleware has already surfaced this session (bounded FIFO)
  seenIds: [],
  // poll cursor — newest event ts we've observed (ISO string), fed back as ?since=
  lastSeenTs: null,
  // becomes true after the first getEvents fulfilment so the middleware can treat
  // the initial backlog as a catch-up (toast feed only, no native fire)
  primed: false,
  // notification-center feed: in-memory, newest-first, deduped by key, capped at
  // MAX_ITEMS. NOT persisted (it's a transient view of recent activity).
  items: [],
  // read-state keys (dedupeKey of dismissed/read notifications). Persisted +
  // bounded so unread counts survive reloads without growing unboundedly.
  readIds: (loadJson(STORAGE_KEYS.READ_IDS, []) || []).slice(-MAX_READ_IDS),
}

const notificationsSlice = createSlice({
  name: 'notifications',
  initialState,
  reducers: {
    setPref(state, action) {
      const { type, enabled } = action.payload
      if (EVENT_TYPE_KEYS.includes(type)) {
        state.prefs[type] = !!enabled
        saveJson(STORAGE_KEYS.PREFS, state.prefs)
      }
    },
    setAllPrefs(state, action) {
      const next = action.payload || {}
      EVENT_TYPE_KEYS.forEach(key => {
        if (typeof next[key] === 'boolean') state.prefs[key] = next[key]
      })
      saveJson(STORAGE_KEYS.PREFS, state.prefs)
    },
    setMuted(state, action) {
      state.muted = !!action.payload
      saveJson(STORAGE_KEYS.MUTED, state.muted)
    },
    setPermission(state, action) {
      state.permission = action.payload
    },
    /**
     * Record that a batch of event ids has been surfaced, and advance the poll
     * cursor. Payload: { ids: string[], lastTs?: string }.
     */
    markSeen(state, action) {
      const { ids = [], lastTs } = action.payload || {}
      if (ids.length) {
        state.seenIds.push(...ids)
        if (state.seenIds.length > MAX_SEEN_IDS) {
          state.seenIds = state.seenIds.slice(
            state.seenIds.length - MAX_SEEN_IDS
          )
        }
      }
      if (lastTs && (!state.lastSeenTs || lastTs > state.lastSeenTs)) {
        state.lastSeenTs = lastTs
      }
    },
    markPrimed(state) {
      state.primed = true
    },
    /**
     * Fold a batch of events into the notification-center feed. Payload:
     * { events: EventDto[] } (the same array the /events poll returns,
     * newest-first). New events are deduped by key and prepended so the feed
     * stays newest-first; an event whose key is already present is dropped (the
     * existing row, with its read-state, wins). Bounded to MAX_ITEMS.
     */
    ingestEvents(state, action) {
      const events = action.payload?.events
      if (!Array.isArray(events) || !events.length) return
      const present = new Set(state.items.map(i => i.dedupeKey))
      // events arrive newest-first; build the new prefix in that same order,
      // skipping anything we already hold (or dupes within this same batch).
      const incoming = []
      for (const e of events) {
        if (!e) continue
        const key = keyOf(e)
        if (!key || present.has(key)) continue
        present.add(key)
        incoming.push({
          id: e.id,
          dedupeKey: key,
          ts: e.ts,
          type: e.type,
          severity: e.severity,
          category: e.category || 'info',
          node: e.node,
          datasetId: e.datasetId,
          table: e.table,
          title: e.title,
          detail: e.detail,
        })
      }
      if (!incoming.length) return
      state.items = [...incoming, ...state.items].slice(0, MAX_ITEMS)
    },
    /** Mark specific keys read. Payload: { keys: string[] }. Persists readIds. */
    markRead(state, action) {
      const keys = action.payload?.keys
      if (!Array.isArray(keys) || !keys.length) return
      const set = new Set(state.readIds)
      let changed = false
      keys.forEach(k => {
        if (k && !set.has(k)) {
          set.add(k)
          changed = true
        }
      })
      if (!changed) return
      state.readIds = [...set].slice(-MAX_READ_IDS)
      saveJson(STORAGE_KEYS.READ_IDS, state.readIds)
    },
    /** Mark every currently-held item read. Persists readIds. */
    markAllRead(state) {
      const set = new Set(state.readIds)
      state.items.forEach(i => set.add(i.dedupeKey))
      state.readIds = [...set].slice(-MAX_READ_IDS)
      saveJson(STORAGE_KEYS.READ_IDS, state.readIds)
    },
    /** Empty the in-memory feed (read-state is left intact + persisted). */
    clearItems(state) {
      state.items = []
    },
  },
})

export const {
  setPref,
  setAllPrefs,
  setMuted,
  setPermission,
  markSeen,
  markPrimed,
  ingestEvents,
  markRead,
  markAllRead,
  clearItems,
} = notificationsSlice.actions

// --- selectors ---
export const selectNotifications = state => state.notifications
export const selectPrefs = state => state.notifications.prefs
export const selectMuted = state => state.notifications.muted
export const selectPermission = state => state.notifications.permission
export const selectLastSeenTs = state => state.notifications.lastSeenTs
export const selectItems = state => state.notifications.items
export const selectReadIds = state => state.notifications.readIds
/** Count of held items whose key is not in readIds. */
export const selectUnreadCount = state => {
  const read = new Set(state.notifications.readIds)
  return state.notifications.items.filter(i => !read.has(i.dedupeKey)).length
}

export default notificationsSlice.reducer
