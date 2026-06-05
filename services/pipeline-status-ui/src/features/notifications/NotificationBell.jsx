import { useCallback, useMemo, useState } from 'react'
import { useDispatch, useSelector } from 'react-redux'

import { Badge, Icon, IconButton, Stack, Tooltip } from '../../components/ui'
import {
  selectMuted,
  selectPermission,
  selectPrefs,
  selectUnreadCount,
  setMuted,
  setPermission,
} from '../../redux/slices/notificationsSlice'
import { EVENT_TYPE_KEYS } from '../../lib/notifications/eventTypes'
import { useGetEventsSummaryQuery } from '../../redux/services/pipelineApi'
import NotificationCenterDrawer from './NotificationCenterDrawer'

const SUMMARY_POLL_MS = 2000

/**
 * NotificationBell — top-bar entry point to the notification center.
 *
 * Primary affordance (the bell button) OPENS the notification center drawer and
 * carries the unread-count badge. A small secondary mute/permission toggle keeps
 * the original native-notification semantics:
 *   unsupported  : toggle hidden (native unavailable)
 *   default      : amber dot; click requests permission
 *   denied       : red, blocked
 *   granted+on   : green; click mutes native popups
 *   granted+muted: muted; click un-mutes
 *
 * Permission requests must come from a user gesture, so requestPermission() is
 * called straight from the toggle's onClick and mirrored into the store.
 */
export default function NotificationBell() {
  const dispatch = useDispatch()
  const permission = useSelector(selectPermission)
  const muted = useSelector(selectMuted)
  const prefs = useSelector(selectPrefs)
  const unread = useSelector(selectUnreadCount)
  const [open, setOpen] = useState(false)

  const supported = permission !== 'unsupported'
  const granted = permission === 'granted'

  // Subscribe to the thin summary endpoint so the badge is correct independently
  // of (and before) the first full /events poll. We don't read its payload here
  // — the badge counts the slice's in-memory items, which the middleware keeps
  // in sync — but keeping the subscription warm means the server-side aggregate
  // is available the moment any other surface wants it, and shares the polling
  // cadence/since-window the listener uses.
  const types = useMemo(() => {
    const enabled = EVENT_TYPE_KEYS.filter(k => prefs[k])
    const set = new Set([...enabled, 'error', 'dlq'])
    return [...set].join(',')
  }, [prefs])
  useGetEventsSummaryQuery(
    { types },
    { pollingInterval: SUMMARY_POLL_MS, refetchOnReconnect: true }
  )

  const requestPermission = useCallback(async () => {
    if (!supported) return
    try {
      const result = await window.Notification.requestPermission()
      dispatch(setPermission(result))
    } catch {
      dispatch(setPermission(window.Notification.permission))
    }
  }, [dispatch, supported])

  const onToggleNative = useCallback(() => {
    if (!supported) return
    if (granted) {
      dispatch(setMuted(!muted))
      return
    }
    requestPermission()
  }, [supported, granted, muted, dispatch, requestPermission])

  const native = describeNative({ supported, granted, muted, permission })

  return (
    <Stack direction="row" alignItems="center" gap={0.25}>
      <Tooltip title="Notifications" arrow placement="bottom">
        <IconButton
          aria-label="open notifications"
          onClick={() => setOpen(true)}
          size="small"
          sx={{ color: '#2A6AF1' }}
        >
          <Badge
            color="error"
            badgeContent={unread}
            max={99}
            overlap="circular"
            sx={{ '& .MuiBadge-badge': { fontSize: 10, height: 16, minWidth: 16 } }}
          >
            <Icon name="bellActive" size={20} color="inherit" />
          </Badge>
        </IconButton>
      </Tooltip>

      {supported ? (
        <Tooltip title={native.tip} arrow placement="bottom">
          <span>
            <IconButton
              aria-label="native notification settings"
              onClick={onToggleNative}
              size="small"
              sx={{ color: native.color }}
            >
              <Badge
                variant="dot"
                overlap="circular"
                invisible={!native.dot}
                sx={{
                  '& .MuiBadge-dot': {
                    backgroundColor: native.dot || 'transparent',
                  },
                }}
              >
                <Icon name={native.icon} size={18} color="inherit" />
              </Badge>
            </IconButton>
          </span>
        </Tooltip>
      ) : null}

      <NotificationCenterDrawer open={open} onClose={() => setOpen(false)} />
    </Stack>
  )
}

/** Mute/permission affordance presentation (mirrors the original bell states). */
function describeNative({ supported, granted, muted, permission }) {
  if (!supported) {
    return {
      icon: 'bellOff',
      color: '#9AA8BD',
      dot: null,
      tip: 'Browser notifications not supported',
    }
  }
  if (granted) {
    if (muted) {
      return {
        icon: 'bellOff',
        color: '#6B829F',
        dot: '#ED8A12',
        tip: 'Native popups muted — click to unmute',
      }
    }
    return {
      icon: 'bellActive',
      color: '#8BC633',
      dot: '#8BC633',
      tip: 'Native popups on — click to mute',
    }
  }
  if (permission === 'denied') {
    return {
      icon: 'bellOff',
      color: '#BE244F',
      dot: '#BE244F',
      tip: 'Notifications blocked in your browser — enable them in site settings',
    }
  }
  return {
    icon: 'bell',
    color: '#6B829F',
    dot: '#ED8A12',
    tip: 'Enable browser notifications',
  }
}
