import { useEffect, useMemo } from 'react'
import { useSelector } from 'react-redux'

import {
  POLL_INTERVALS,
  useGetEventsQuery,
} from '../../redux/services/pipelineApi'
import {
  selectLastSeenTs,
  selectMuted,
  selectPrefs,
} from '../../redux/slices/notificationsSlice'
import { EVENT_TYPE_KEYS } from './eventTypes'

/**
 * Headless component that owns the /events polling subscription. Rendering it
 * once (in BaseLayout) keeps a 2s poll alive for the lifetime of the app; the
 * notificationMiddleware does the actual diff + notify work off each fulfilment.
 *
 * It scopes the request to the user's opted-in types (so muted streams aren't
 * even transported) and passes lastSeenTs as `since` so the backend returns only
 * the delta. When the user toggles a type on, that type's id re-subscribes the
 * query and its events start flowing without a reload.
 */
export default function NotificationsListener() {
  const prefs = useSelector(selectPrefs)
  const since = useSelector(selectLastSeenTs)
  const muted = useSelector(selectMuted)

  // CSV of enabled types. Errors and DLQ are always requested even if the user
  // muted everything, so the toast feed still records faults (the global mute
  // only suppresses *native* popups, not the in-app feed). If nothing is enabled
  // we still poll for error/dlq.
  const types = useMemo(() => {
    const enabled = EVENT_TYPE_KEYS.filter(k => prefs[k])
    const always = ['error', 'dlq']
    const set = new Set([...enabled, ...always])
    return [...set].join(',')
  }, [prefs])

  const queryArg = useMemo(() => ({ since, types }), [since, types])

  const { refetch } = useGetEventsQuery(queryArg, {
    pollingInterval: POLL_INTERVALS.FAST,
    refetchOnReconnect: true,
    // we don't want a focus refetch to double-fire the diff; the 2s poll covers it
    refetchOnFocus: false,
  })

  // When un-muting, pull immediately so native popups resume without waiting a
  // full poll interval (muted only gates native fire, but this keeps UX snappy).
  useEffect(() => {
    if (!muted) refetch()
  }, [muted, refetch])

  return null
}
