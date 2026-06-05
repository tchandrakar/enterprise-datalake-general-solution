// Settings page — REPLICA, rebuilt on @mui directly + the shared
// `components/mui` layer. Grouped SectionCards of config values / toggles:
//   1. Appearance     — light/dark theme pref via the shared useColorMode hook
//   2. Notifications  — browser permission, global mute, per-event-type matrix
//                       (persisted live via notificationsSlice → localStorage)
//   3. Build          — read-only Vite build-time config (VITE_*)
//   4. Architecture   — locked infra endpoints (Iceberg / Spark / Trino / Kafka)
//
// No control-plane RTK Query data — settings are local UI/notification prefs.
// Notification state comes from the existing redux slice (NOT modified) and the
// appearance toggle reads/writes the shared `useColorMode` adapter hook.

import { useCallback } from 'react'
import PropTypes from 'prop-types'
import { useDispatch, useSelector } from 'react-redux'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import Divider from '@mui/material/Divider'
import FormControlLabel from '@mui/material/FormControlLabel'
import Stack from '@mui/material/Stack'
import Switch from '@mui/material/Switch'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'

import NotificationsActiveOutlinedIcon from '@mui/icons-material/NotificationsActiveOutlined'
import NotificationsOffOutlinedIcon from '@mui/icons-material/NotificationsOffOutlined'
import NotificationsNoneOutlinedIcon from '@mui/icons-material/NotificationsNoneOutlined'
import TuneOutlinedIcon from '@mui/icons-material/TuneOutlined'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'
import LockOutlinedIcon from '@mui/icons-material/LockOutlined'
import DarkModeOutlinedIcon from '@mui/icons-material/DarkModeOutlined'
import LightModeOutlinedIcon from '@mui/icons-material/LightModeOutlined'

import { PageHeader, SectionCard, StatusChip } from '../../components/mui'
import { useColorMode } from '../../components/ui'
import { EVENT_TYPES } from '../../lib/notifications/eventTypes'
import usePageTitle from '../../hooks/usePageTitle'
import {
  selectMuted,
  selectPermission,
  selectPrefs,
  setMuted,
  setPermission,
  setPref,
} from '../../redux/slices/notificationsSlice'

// ---------------------------------------------------------------------------
// Browser-permission presentation. `status` folds into the shared StatusChip
// vocabulary so the chip color matches the rest of the app / DAG.
// ---------------------------------------------------------------------------
const PERMISSION_META = {
  unsupported: {
    label: 'Not supported by this browser',
    status: 'unknown',
    icon: <NotificationsOffOutlinedIcon fontSize="small" />,
  },
  default: {
    label: 'Not yet enabled',
    status: 'warning',
    icon: <NotificationsNoneOutlinedIcon fontSize="small" />,
  },
  denied: {
    label: 'Blocked in browser settings',
    status: 'error',
    icon: <NotificationsOffOutlinedIcon fontSize="small" />,
  },
  granted: {
    label: 'Enabled',
    status: 'ok',
    icon: <NotificationsActiveOutlinedIcon fontSize="small" />,
  },
}

// ---------------------------------------------------------------------------
// Read-only config row — label on the left, monospace value on the right.
// ---------------------------------------------------------------------------
function ConfigRow({ label, value = '', last = false }) {
  return (
    <Stack
      direction={{ xs: 'column', sm: 'row' }}
      sx={{
        py: 1.25,
        gap: { xs: 0.25, sm: 2 },
        ...(last
          ? {}
          : { borderBottom: theme => `1px solid ${theme.palette.divider}` }),
      }}
    >
      <Typography
        variant="body2"
        sx={{ color: 'text.secondary', width: { sm: 220 }, flexShrink: 0 }}
      >
        {label}
      </Typography>
      <Typography
        variant="body2"
        sx={{
          fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
          fontSize: 12.5,
          wordBreak: 'break-all',
          color: value ? 'text.primary' : 'text.disabled',
        }}
      >
        {value || '—'}
      </Typography>
    </Stack>
  )
}
ConfigRow.propTypes = {
  label: PropTypes.string.isRequired,
  value: PropTypes.node,
  last: PropTypes.bool,
}

// ---------------------------------------------------------------------------
// Notifications group — permission + global mute + per-event-type matrix.
// All state lives in notificationsSlice (writes localStorage on every change).
// ---------------------------------------------------------------------------
function NotificationsCard() {
  const theme = useTheme()
  const dispatch = useDispatch()
  const prefs = useSelector(selectPrefs)
  const muted = useSelector(selectMuted)
  const permission = useSelector(selectPermission)

  const meta = PERMISSION_META[permission] || PERMISSION_META.default
  const canEnable = permission !== 'granted' && permission !== 'unsupported'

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
    <SectionCard
      title="Notifications"
      subheader="Native browser notifications for pipeline events. The in-app feed always records events regardless of these settings."
      icon={<NotificationsActiveOutlinedIcon fontSize="small" />}
      actions={<StatusChip status={meta.status} label={meta.label} />}
    >
      {/* Permission + global mute */}
      <Stack
        direction={{ xs: 'column', sm: 'row' }}
        alignItems={{ xs: 'flex-start', sm: 'center' }}
        justifyContent="space-between"
        gap={1.5}
        sx={{
          p: 1.5,
          borderRadius: 1.5,
          backgroundColor: alpha(theme.palette.text.primary, 0.03),
          border: `1px solid ${theme.palette.divider}`,
        }}
      >
        <Stack direction="row" alignItems="center" gap={1.25}>
          <Box sx={{ color: 'text.secondary', display: 'flex' }}>
            {meta.icon}
          </Box>
          <Box>
            <Typography sx={{ fontWeight: 600, fontSize: 13 }}>
              Browser permission
            </Typography>
            <Typography variant="caption" color="text.secondary">
              {meta.label}
            </Typography>
          </Box>
        </Stack>
        {canEnable ? (
          <Button size="small" variant="outlined" onClick={handleEnable}>
            Enable
          </Button>
        ) : null}
      </Stack>

      <FormControlLabel
        sx={{ mt: 1.5, ml: 0 }}
        control={
          <Switch
            checked={muted}
            onChange={handleToggleMute}
            disabled={permission !== 'granted'}
          />
        }
        label={
          <Typography variant="body2">
            Mute all native notifications{' '}
            <Typography
              component="span"
              variant="caption"
              color="text.secondary"
            >
              (the in-app feed still records events)
            </Typography>
          </Typography>
        }
      />

      <Divider sx={{ my: 2 }} />

      <Typography
        variant="subtitle2"
        sx={{ mb: 1, fontWeight: 700, fontSize: 12.5 }}
      >
        Notify me about
      </Typography>
      <Stack>
        {EVENT_TYPES.map((t, i) => (
          <Stack
            key={t.key}
            direction="row"
            alignItems="center"
            justifyContent="space-between"
            gap={2}
            sx={{
              py: 1,
              ...(i === EVENT_TYPES.length - 1
                ? {}
                : {
                    borderBottom: theme2 =>
                      `1px solid ${theme2.palette.divider}`,
                  }),
            }}
          >
            <Box sx={{ minWidth: 0 }}>
              <Stack direction="row" alignItems="center" gap={1}>
                <Typography sx={{ fontWeight: 600, fontSize: 13 }}>
                  {t.label}
                </Typography>
                {t.collapse ? (
                  <Chip
                    label="collapsed"
                    size="small"
                    variant="outlined"
                    sx={{ height: 18, fontSize: 10 }}
                  />
                ) : null}
              </Stack>
              <Typography variant="caption" color="text.secondary">
                {t.description}
              </Typography>
            </Box>
            <Switch
              checked={prefs[t.key] !== false}
              onChange={handleToggleType(t.key)}
              inputProps={{ 'aria-label': `Notify about ${t.label}` }}
            />
          </Stack>
        ))}
      </Stack>
    </SectionCard>
  )
}

// ---------------------------------------------------------------------------
// Page
// ---------------------------------------------------------------------------
export default function SettingsPage() {
  usePageTitle('Settings')
  const env = import.meta.env
  const { mode, toggle } = useColorMode() || {}
  const isDark = mode === 'dark'

  const buildRows = [
    { label: 'App name', value: env.VITE_APP_NAME },
    { label: 'API base', value: env.VITE_API_BASE },
    { label: 'Status poll (ms)', value: env.VITE_POLL_INTERVAL_MS },
    { label: 'Topology poll (ms)', value: env.VITE_TOPOLOGY_POLL_MS },
    { label: 'Mode', value: env.MODE },
  ]

  const archRows = [
    { label: 'Iceberg warehouse', value: 's3a://warehouse/' },
    {
      label: 'Catalog (JDBC)',
      value: 'jdbc:postgresql://postgres:5432/iceberg_catalog',
    },
    { label: 'Spark master', value: 'spark://spark-master:7077' },
    { label: 'Trino', value: 'http://trino:8080' },
    {
      label: 'Kafka topics',
      value:
        'ingest.events.nppes, ingest.events.dac, ingest.events.openpayments',
    },
  ]

  return (
    <>
      <PageHeader
        title="Settings"
        subtitle="Local UI preferences plus read-only build-time and infrastructure config. Pipeline & infra knobs live in the control-plane API and Spark configs."
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 4 }}>
        <Stack gap={2.5} sx={{ maxWidth: 880 }}>
          {/* Appearance — local UI pref via the shared color-mode adapter */}
          {toggle ? (
            <SectionCard
              title="Appearance"
              subheader="Theme preference for this browser."
              icon={<TuneOutlinedIcon fontSize="small" />}
            >
              <FormControlLabel
                sx={{ ml: 0 }}
                control={<Switch checked={isDark} onChange={toggle} />}
                label={
                  <Stack direction="row" alignItems="center" gap={1}>
                    {isDark ? (
                      <DarkModeOutlinedIcon fontSize="small" />
                    ) : (
                      <LightModeOutlinedIcon fontSize="small" />
                    )}
                    <Typography variant="body2">
                      {isDark ? 'Dark mode' : 'Light mode'}
                    </Typography>
                  </Stack>
                }
              />
            </SectionCard>
          ) : null}

          {/* Notifications */}
          <NotificationsCard />

          {/* Build config (read-only Vite env) */}
          <SectionCard
            title="Build"
            subheader="Read-only build-time config (Vite VITE_*)."
            icon={<StorageOutlinedIcon fontSize="small" />}
          >
            <Box>
              {buildRows.map((r, i) => (
                <ConfigRow
                  key={r.label}
                  label={r.label}
                  value={r.value}
                  last={i === buildRows.length - 1}
                />
              ))}
            </Box>
          </SectionCard>

          {/* Architecture (locked) */}
          <SectionCard
            title="Architecture"
            subheader="Fixed infrastructure endpoints — wired at deploy time."
            icon={<LockOutlinedIcon fontSize="small" />}
            actions={<Chip label="locked" size="small" variant="outlined" />}
          >
            <Box>
              {archRows.map((r, i) => (
                <ConfigRow
                  key={r.label}
                  label={r.label}
                  value={r.value}
                  last={i === archRows.length - 1}
                />
              ))}
            </Box>
          </SectionCard>
        </Stack>
      </Box>
    </>
  )
}
