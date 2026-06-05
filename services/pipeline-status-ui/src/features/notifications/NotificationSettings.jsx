import { useCallback } from 'react'
import PropTypes from 'prop-types'
import { useDispatch, useSelector } from 'react-redux'

import {
  Box,
  Button,
  Card,
  FormControlLabel,
  Icon,
  Stack,
  Switch,
  Typography,
} from '../../components/ui'
import { EVENT_TYPES } from '../../lib/notifications/eventTypes'
import {
  selectMuted,
  selectPermission,
  selectPrefs,
  setMuted,
  setPermission,
  setPref,
} from '../../redux/slices/notificationsSlice'

const PERMISSION_MAP = {
  unsupported: {
    label: 'Not supported by this browser',
    color: '#9AA8BD',
    icon: 'bellOff',
  },
  default: { label: 'Not yet enabled', color: '#ED8A12', icon: 'bell' },
  denied: {
    label: 'Blocked in browser settings',
    color: '#BE244F',
    icon: 'bellOff',
  },
  granted: { label: 'Enabled', color: '#8BC633', icon: 'bellActive' },
}

function PermissionRow({ permission, onEnable }) {
  const m = PERMISSION_MAP[permission] || PERMISSION_MAP.default
  return (
    <Stack
      direction="row"
      alignItems="center"
      justifyContent="space-between"
      sx={{ py: 0.75 }}
    >
      <Stack direction="row" alignItems="center" gap={1}>
        <Icon name={m.icon} size={18} color={m.color} />
        <Box>
          <Typography sx={{ fontSize: 12, fontWeight: 600 }}>
            Browser permission
          </Typography>
          <Typography sx={{ fontSize: 11, color: m.color }}>
            {m.label}
          </Typography>
        </Box>
      </Stack>
      {permission !== 'granted' && permission !== 'unsupported' ? (
        <Button size="small" variant="outlined" onClick={onEnable}>
          Enable
        </Button>
      ) : null}
    </Stack>
  )
}
PermissionRow.propTypes = {
  permission: PropTypes.oneOf(['unsupported', 'default', 'denied', 'granted'])
    .isRequired,
  onEnable: PropTypes.func.isRequired,
}

/**
 * NotificationSettings — embedded in the Settings page. Permission + global mute
 * card, plus the per-event-type opt-in matrix. Each switch persists immediately
 * via notificationsSlice (which writes localStorage).
 */
export default function NotificationSettings() {
  const dispatch = useDispatch()
  const prefs = useSelector(selectPrefs)
  const muted = useSelector(selectMuted)
  const permission = useSelector(selectPermission)

  const handleEnable = useCallback(async () => {
    if (
      typeof window === 'undefined' ||
      typeof window.Notification === 'undefined'
    )
      return
    try {
      const result = await window.Notification.requestPermission()
      dispatch(setPermission(result))
    } catch {
      dispatch(setPermission(window.Notification.permission))
    }
  }, [dispatch])

  const handleToggleType = useCallback(
    type => (_e, checked) => dispatch(setPref({ type, enabled: checked })),
    [dispatch]
  )

  const handleToggleMute = useCallback(
    (_e, checked) => dispatch(setMuted(checked)),
    [dispatch]
  )

  return (
    <Box>
      <Typography sx={{ fontWeight: 700, fontSize: 13, mb: 1 }}>
        Notifications
      </Typography>

      <Card sx={{ p: 2, mb: 2 }}>
        <PermissionRow permission={permission} onEnable={handleEnable} />
        <FormControlLabel
          sx={{ mt: 0.5, ml: 0 }}
          control={
            <Switch
              checked={muted}
              onChange={handleToggleMute}
              disabled={permission !== 'granted'}
            />
          }
          label={
            <Typography sx={{ fontSize: 12 }}>
              Mute all native notifications (the in-app feed still records
              events)
            </Typography>
          }
        />
      </Card>

      <Card sx={{ p: 2 }}>
        <Typography sx={{ fontWeight: 700, fontSize: 12, mb: 1 }}>
          Notify me about
        </Typography>
        <Stack>
          {EVENT_TYPES.map(t => (
            <Stack
              key={t.key}
              direction="row"
              alignItems="center"
              justifyContent="space-between"
              sx={{
                py: 0.5,
                borderBottom: theme => `1px solid ${theme.palette.divider}`,
              }}
            >
              <Box sx={{ pr: 2 }}>
                <Typography sx={{ fontSize: 12, fontWeight: 600 }}>
                  {t.label}
                </Typography>
                <Typography sx={{ fontSize: 11, color: 'text.secondary' }}>
                  {t.description}
                </Typography>
              </Box>
              <Switch
                checked={prefs[t.key] !== false}
                onChange={handleToggleType(t.key)}
              />
            </Stack>
          ))}
        </Stack>
      </Card>
    </Box>
  )
}
