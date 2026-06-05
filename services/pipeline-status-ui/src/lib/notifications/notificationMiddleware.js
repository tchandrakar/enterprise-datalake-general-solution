// Redux middleware that turns control-plane /events polling deltas into
// notifications. It hangs off RTK Query's getEvents fulfilment actions, diffs
// the returned events against the seen-id set in notificationsSlice, and for
// every genuinely-new event that passes the user's per-type opt-in it:
//
//   1. enqueues a notistack toast (the always-on in-app feed), and
//   2. if Notification.permission === 'granted' AND not globally muted, fires a
//      browser Notification — coalescing to at most one native popup per node
//      per NATIVE_COALESCE_MS, and collapsing a burst of gold commits into a
//      single "N gold marts refreshed" popup.
//
// Catch-up rule: the very first fulfilment after load (the initial backlog) is
// replayed into the toast feed ONLY — no native popups — so a user opening the
// dashboard isn't machine-gunned with OS notifications for old activity.
//
// The middleware is intentionally self-contained (no React) so it works the same
// whether or not a component is mounted; the NotificationsListener component only
// exists to drive the polling subscription.

import { enqueueSnackbar } from 'notistack'

import { pipelineApi } from '../../redux/services/pipelineApi'
import {
  ingestEvents,
  markPrimed,
  markSeen,
} from '../../redux/slices/notificationsSlice'
import {
  EVENT_TYPE_BY_KEY,
  variantForCategory,
  variantForType,
} from './eventTypes'

// At most one native notification per node within this window.
const NATIVE_COALESCE_MS = 10_000
// Gold commits arrive in bursts; collapse anything within this window into one.
const GOLD_COLLAPSE_MS = 10_000
// Cap on how many backlog events the initial (catch-up) load may toast.
const CATCHUP_TOAST_LIMIT = 5

// node -> last native-notification epoch ms (module-scoped; survives re-renders).
const lastNativeByNode = new Map()
// rolling buffer of recent gold-commit events awaiting a collapsed native fire.
let goldBurst = []
let goldTimer = null

function nativeSupported() {
  return (
    typeof window !== 'undefined' && typeof window.Notification !== 'undefined'
  )
}

function canFireNative(state) {
  if (!nativeSupported()) return false
  if (state.notifications.muted) return false
  return window.Notification.permission === 'granted'
}

function toastFor(event) {
  // notistack feed — always fires for opted-in types (catch-up included).
  // Prefer the server-derived category for the variant (it folds severity in,
  // e.g. a failed silver_commit is category 'error'); fall back to the per-type
  // variant for events without a category.
  const variant = variantForCategory(event.category) || variantForType(event.type)
  const isError = event.category === 'error' || event.type === 'error'
  enqueueSnackbar({
    variant,
    message: event.title || event.detail || event.type,
    autoHideDuration: isError ? 6000 : 3000,
  })
}

function fireNative(title, body, tag) {
  try {
    // tag de-dupes/replaces an existing OS popup for the same node, so a noisy
    // node updates one popup in place rather than stacking many.
    // eslint-disable-next-line no-new
    new window.Notification(title, {
      body: body || '',
      tag: tag || 'datalake',
      renotify: false,
    })
  } catch {
    // Some browsers throw if constructed without a SW in certain contexts —
    // the toast already delivered the signal, so swallow.
  }
}

function flushGoldBurst() {
  goldTimer = null
  const burst = goldBurst
  goldBurst = []
  if (!burst.length) return
  if (burst.length === 1) {
    const e = burst[0]
    fireNative(e.title || 'Gold commit', e.detail, e.node || 'gold')
    return
  }
  const nodes = new Set(burst.map(e => e.node).filter(Boolean))
  const body =
    nodes.size > 1 ? `${nodes.size} marts updated` : burst[0].detail || ''
  fireNative(`${burst.length} gold marts refreshed`, body, 'gold')
}

function scheduleGold(event) {
  goldBurst.push(event)
  if (!goldTimer) {
    goldTimer = setTimeout(flushGoldBurst, GOLD_COLLAPSE_MS)
  }
}

function maybeFireNative(event, nowMs) {
  // Collapse the high-volume gold stream into a single coalesced popup.
  if (EVENT_TYPE_BY_KEY[event.type]?.collapse) {
    scheduleGold(event)
    return
  }
  const node = event.node || event.type
  const last = lastNativeByNode.get(node) || 0
  if (nowMs - last < NATIVE_COALESCE_MS) {
    // within the per-node window — toast already fired, skip the native popup.
    return
  }
  lastNativeByNode.set(node, nowMs)
  fireNative(event.title || event.type, event.detail, node)
}

/**
 * Build the RTK middleware. We match getEvents fulfilments explicitly rather
 * than sniffing action.type strings so a future endpoint rename can't silently
 * break notifications.
 */
export const notificationMiddleware = store => next => action => {
  const result = next(action)

  if (!pipelineApi.endpoints.getEvents.matchFulfilled(action)) {
    return result
  }

  const events = Array.isArray(action.payload) ? action.payload : []
  if (!events.length) {
    return result
  }

  const state = store.getState()
  const { prefs, seenIds, primed } = state.notifications
  const seen = new Set(seenIds)
  const allowNative = canFireNative(state)
  const nowMs = Date.now()

  const newIds = []
  let maxTs = state.notifications.lastSeenTs || null

  // Backend returns newest-first; replay oldest-first so toast order reads naturally.
  const ordered = [...events].reverse()

  // On the very first (catch-up) fulfilment the whole backlog is "new". Toasting
  // all of it would flood the feed, so cap the catch-up replay to the most recent
  // few opted-in events; the rest are still marked seen (so they never re-fire),
  // they just don't toast. Steady-state polls (primed) toast every new event.
  const optedInEligible = event => {
    const descriptor = EVENT_TYPE_BY_KEY[event.type]
    return descriptor ? prefs[event.type] !== false : true
  }
  // For the catch-up pass, count how many new+opted-in events there are up front
  // so we can toast only the last `CATCHUP_TOAST_LIMIT` of them as we iterate
  // oldest→newest (a single running counter, no nested scan).
  let totalOptedNew = 0
  if (!primed) {
    ordered.forEach(e => {
      if (e && e.id && !seen.has(e.id) && optedInEligible(e)) totalOptedNew += 1
    })
  }
  let optedNewSeen = 0

  ordered.forEach(event => {
    if (!event || !event.id) return
    if (event.ts && (!maxTs || event.ts > maxTs)) maxTs = event.ts
    if (seen.has(event.id)) return
    newIds.push(event.id)

    // per-type opt-in gate (an unknown type defaults to allowed so we never
    // silently drop a newly-added backend type before the catalog is updated).
    if (!optedInEligible(event)) return

    if (primed) {
      // steady state: toast every new event + (maybe) a native popup.
      toastFor(event)
      if (allowNative) {
        maybeFireNative(event, nowMs)
      }
    } else {
      // catch-up: toast only the most recent CATCHUP_TOAST_LIMIT events (those
      // whose 1-based position from the end is within the limit); never fire a
      // native popup for the backlog.
      optedNewSeen += 1
      if (totalOptedNew - optedNewSeen < CATCHUP_TOAST_LIMIT) {
        toastFor(event)
      }
    }
  })

  if (newIds.length || (maxTs && maxTs !== state.notifications.lastSeenTs)) {
    store.dispatch(markSeen({ ids: newIds, lastTs: maxTs }))
  }
  if (!primed) {
    store.dispatch(markPrimed())
  }

  // Keep the notification center in sync off the SAME poll (no second fetch).
  // The slice dedupes by key, so re-seeing an event in a later poll is a no-op;
  // we pass the full payload (newest-first) regardless of the toast/native gates
  // above so the feed reflects everything the user opted to transport — including
  // backlog on the catch-up pass and per-type-muted-but-still-fetched streams.
  store.dispatch(ingestEvents({ events }))

  return result
}

export default notificationMiddleware
