// DESIGN LAYER — app status pill. See ./README.md.
//
// Maps the normalized pipeline status vocabulary
//   running | idle | lagging | error | paused | ok | healthy | degraded |
//   down | stopped | unknown | failed | warning
// to theme.palette.status tokens. The backend emits a smaller raw vocabulary
// (NodeStatus.state = OK|DEGRADED|DOWN|UNKNOWN, JobInfo.state = RUNNING|PAUSED|
// FAILED|…); `normalizeStatus` folds both into the token keys above.

import PropTypes from 'prop-types'

import { Chip, alpha, useTheme } from './primitives'
import Icon from './Icon'
import { STATUS_TOKENS } from '../../theme'

// Raw backend / free-form status -> token key.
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
  unknown: 'unknown',
}

const ICON_FOR = {
  ok: 'success',
  healthy: 'success',
  running: 'success',
  idle: 'paused',
  degraded: 'warning',
  lagging: 'warning',
  paused: 'paused',
  warning: 'warning',
  down: 'error',
  error: 'error',
  failed: 'error',
  stopped: 'circle',
  empty: 'inbox',
  unknown: 'circle',
}

/** Fold a raw status string into a token key (defaults to 'unknown'). */
export function normalizeStatus(raw) {
  const k = (raw || '')
    .toString()
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, '_')
  return ALIASES[k] || (STATUS_TOKENS[k] ? k : 'unknown')
}

/** Resolve a status color straight from the theme tokens (used by the DAG). */
export function getStatusColor(theme, raw) {
  const key = normalizeStatus(raw)
  return theme.palette.status[key]?.color || theme.palette.status.unknown.color
}

// Pipeline layer-group → brand accent. Keys match the layer-group vocabulary in
// features/pipeline/topologyOverlay (producer/bronze/silver/gold/trino/other);
// values resolve to a stable brand color so the DAG can tint nodes, edges, and
// the minimap by layer. Brand colors live in the theme — this is the design
// layer, so reading them here (not in features/) keeps the segregation intact.
const LAYER_GROUP_TO_BRAND = {
  producer: 'indigo',
  bronze: 'amber',
  silver: 'blue',
  gold: 'green',
  trino: 'blueDark',
  other: 'gray',
}

/**
 * Resolve a color for a pipeline layer-group key (producer/bronze/silver/gold/
 * trino/other) from the theme brand ramp. Unknown keys fall back to the neutral
 * gray. Used by the React Flow DAG to color nodes/edges/minimap by layer.
 */
export function getLayerColor(theme, layerGroupKey) {
  const brand = theme.palette.brand || {}
  const slot = LAYER_GROUP_TO_BRAND[layerGroupKey] || 'gray'
  return brand[slot] || brand.gray || theme.palette.text.secondary
}

export default function StatusPill({
  status = '',
  size = 'small',
  showBg = true,
}) {
  const theme = useTheme()
  const key = normalizeStatus(status)
  const token = theme.palette.status[key] || theme.palette.status.unknown
  const label = token.label || key

  return (
    <Chip
      size={size}
      icon={
        <Icon name={ICON_FOR[key] || 'circle'} size={14} color={token.color} />
      }
      label={label}
      sx={{
        backgroundColor: showBg ? alpha(token.color, 0.14) : 'transparent',
        color: token.color,
        border: showBg ? 'none' : `1px solid ${alpha(token.color, 0.4)}`,
        borderRadius: 1,
        fontWeight: 600,
        '& .MuiChip-icon': { color: token.color, ml: 0.5 },
      }}
    />
  )
}

StatusPill.propTypes = {
  status: PropTypes.string,
  size: PropTypes.oneOf(['small', 'medium']),
  showBg: PropTypes.bool,
}
