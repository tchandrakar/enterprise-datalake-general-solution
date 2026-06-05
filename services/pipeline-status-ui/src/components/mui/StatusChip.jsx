// Shared page component (plain @mui).
//
// StatusChip — a pill colored from theme.palette.status. It folds a raw backend
// status string (NodeStatus.state = OK|DEGRADED|DOWN|UNKNOWN, JobInfo.state =
// RUNNING|PAUSED|FAILED|…, or any free-form word) into the normalized status
// vocabulary and tints itself from the matching status token. Pages use this so
// the page-side status colors match the DAG (which uses the same theme tokens).

import PropTypes from 'prop-types'

import Chip from '@mui/material/Chip'
import { alpha, useTheme } from '@mui/material/styles'
import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutline'
import WarningAmberOutlinedIcon from '@mui/icons-material/WarningAmberOutlined'
import ErrorOutlineIcon from '@mui/icons-material/ErrorOutline'
import PauseCircleOutlineIcon from '@mui/icons-material/PauseCircleOutline'
import RadioButtonUncheckedOutlinedIcon from '@mui/icons-material/RadioButtonUncheckedOutlined'

import { STATUS_TOKENS } from '../../theme'

// Raw backend / free-form status -> token key. Mirrors the adapter StatusPill
// vocabulary so pages and the DAG normalize identically.
const ALIASES = {
  ok: 'ok',
  healthy: 'healthy',
  running: 'running',
  active: 'running',
  completed: 'ok',
  finished: 'ok',
  succeeded: 'ok',
  submitted: 'running',

  idle: 'idle',
  not_running: 'idle',
  starting: 'idle',

  degraded: 'degraded',
  lagging: 'lagging',
  pending: 'lagging',
  retrying: 'lagging',
  paused: 'paused',
  warn: 'warning',
  warning: 'warning',

  down: 'down',
  error: 'error',
  failed: 'failed',
  fatal: 'error',
  crashed: 'failed',
  killed: 'failed',
  dead: 'failed',

  stopped: 'stopped',
  empty: 'empty',
  unknown: 'unknown',
}

const ICON_FOR = {
  ok: CheckCircleOutlineIcon,
  healthy: CheckCircleOutlineIcon,
  running: CheckCircleOutlineIcon,
  idle: PauseCircleOutlineIcon,
  degraded: WarningAmberOutlinedIcon,
  lagging: WarningAmberOutlinedIcon,
  paused: PauseCircleOutlineIcon,
  warning: WarningAmberOutlinedIcon,
  down: ErrorOutlineIcon,
  error: ErrorOutlineIcon,
  failed: ErrorOutlineIcon,
  stopped: RadioButtonUncheckedOutlinedIcon,
  empty: RadioButtonUncheckedOutlinedIcon,
  unknown: RadioButtonUncheckedOutlinedIcon,
}

/** Fold a raw status string into a status-token key (defaults to 'unknown'). */
export function normalizeStatus(raw) {
  const k = (raw || '')
    .toString()
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, '_')
  return ALIASES[k] || (STATUS_TOKENS[k] ? k : 'unknown')
}

export default function StatusChip({
  status = '',
  label = null,
  size = 'small',
  variant = 'soft',
  showIcon = true,
}) {
  const theme = useTheme()
  const key = normalizeStatus(status)
  const token = theme.palette.status[key] || theme.palette.status.unknown
  const text = label ?? token.label ?? key
  const IconCmp = ICON_FOR[key] || RadioButtonUncheckedOutlinedIcon

  const soft = variant === 'soft'
  const outline = variant === 'outline'

  return (
    <Chip
      size={size}
      icon={
        showIcon ? (
          <IconCmp style={{ fontSize: 14, color: token.color }} />
        ) : undefined
      }
      label={text}
      sx={{
        backgroundColor: soft ? alpha(token.color, 0.14) : 'transparent',
        color: token.color,
        border: outline ? `1px solid ${alpha(token.color, 0.45)}` : 'none',
        fontWeight: 600,
        '& .MuiChip-icon': { color: token.color, ml: 0.5 },
      }}
    />
  )
}

StatusChip.propTypes = {
  status: PropTypes.string,
  label: PropTypes.node,
  size: PropTypes.oneOf(['small', 'medium']),
  variant: PropTypes.oneOf(['soft', 'outline']),
  showIcon: PropTypes.bool,
}
