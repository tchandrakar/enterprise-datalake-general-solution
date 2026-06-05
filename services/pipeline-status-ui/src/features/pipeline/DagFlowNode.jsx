// DagFlowNode — the React Flow custom node for the interactive pipeline DAG.
//
// A richer, more interactive successor to the old PipelineNode card. Layout:
//
//   ┌─[layer accent stripe]──────────────────────────────────────┐
//   │ [kind icon]  Label                       [LAYER] [snapshot] │
//   │              kind · throughput · lag                        │
//   │              [StatusPill]            rows · last batch       │
//   │              [60s sparkline]                                 │
//   └──[Handle]──────────────────────────────────────[Handle]─────┘
//
// Interactivity upgrades over the old card:
//   - a left accent stripe + a LAYER badge tinted by the node's layer-group,
//   - a "dimmed" state (data.dimmed) so hovering/selecting an edge can fade the
//     rest of the graph and spotlight a path,
//   - a "highlighted" state (data.highlighted) that raises + ring-outlines the
//     node when it is part of the focused path / selection,
//   - handle positions that follow the layout direction (LR vs TB).
//
// @xyflow/react is the graph engine (allowed in features/pipeline). All visuals
// come from components/ui + theme — no direct @mui import here.

import { Handle, Position } from '@xyflow/react'
import PropTypes from 'prop-types'
import { memo } from 'react'

import {
  Box,
  Icon,
  IconButton,
  MetricSparkline,
  SnapshotChip,
  StatusPill,
  Stack,
  Tooltip,
  Typography,
  getLayerColor,
  getStatusColor,
  useTheme,
} from '../../components/ui'
import { configForNode } from './nodeTypeConfig'
import { layerGroupOf } from './topologyOverlay'
import {
  formatLagSeconds,
  formatNumber,
  formatRelativeTime,
  formatThroughput,
} from '../../utils/formatters'

export const NODE_WIDTH = 248
export const NODE_HEIGHT = 138

const KIND_ICON = {
  source: 'source',
  service: 'service',
  topic: 'topic',
  spark_streaming: 'spark_streaming',
  spark_batch: 'spark_batch',
  table: 'table',
  query: 'trino',
}

const LAYER_LABEL = {
  producer: 'PROD',
  bronze: 'BRONZE',
  silver: 'SILVER',
  gold: 'GOLD',
  trino: 'TRINO',
  other: 'NODE',
}

function DagFlowNode({ data = {}, selected = false, isConnectable = false }) {
  const theme = useTheme()
  const {
    label,
    kind,
    status,
    rowsPerSec,
    lagSeconds,
    rowCount,
    lastBatchAt,
    lastUpdated,
    snapshotId,
    sparkline,
    custom,
    // layout direction threaded from the canvas so handles + accent follow it
    horizontal = true,
    // focus states driven by hover/selection in the canvas
    dimmed = false,
    highlighted = false,
    // edit-mode plumbing
    editMode,
    onEditNode,
    onDeleteNode,
    nodeId,
  } = data || {}

  const statusColor = getStatusColor(theme, status)
  const layerKey = layerGroupOf({ layer: data.layer })
  const layerColor = getLayerColor(theme, layerKey)
  const cfg = configForNode({ data })
  const iconName = cfg.icon || KIND_ICON[kind] || 'circle'

  // Selection wins over the path-highlight ring; both lift the card.
  const ringColor = selected ? theme.palette.primary.main : layerColor
  const raised = selected || highlighted

  const stop = fn => evt => {
    evt.stopPropagation()
    if (fn) fn(nodeId)
  }

  const handleStyle = {
    background: isConnectable ? theme.palette.primary.main : layerColor,
    width: isConnectable ? 11 : 9,
    height: isConnectable ? 11 : 9,
    border: `2px solid ${theme.palette.background.paper}`,
  }

  return (
    <Box
      sx={{
        position: 'relative',
        width: NODE_WIDTH,
        backgroundColor: 'background.paper',
        border: theme1 =>
          `${raised ? 2 : 1}px solid ${
            raised ? ringColor : theme1.palette.divider
          }`,
        borderRadius: 1.5,
        boxShadow: raised
          ? `0 8px 22px 0 ${ringColor}33`
          : '0 1px 2px rgba(20, 30, 50, 0.06)',
        // Left accent stripe colored by layer (via inset border on a pseudo box).
        overflow: 'hidden',
        pl: 1.5,
        pr: 1.25,
        py: 1.25,
        cursor: 'pointer',
        opacity: dimmed ? 0.32 : 1,
        filter: dimmed ? 'saturate(0.6)' : 'none',
        transition:
          'box-shadow 140ms ease, border-color 140ms ease, opacity 140ms ease, filter 140ms ease',
        '&:hover': { borderColor: ringColor, boxShadow: `0 8px 22px 0 ${ringColor}33` },
        '&::before': {
          content: '""',
          position: 'absolute',
          left: 0,
          top: 0,
          bottom: 0,
          width: 4,
          backgroundColor: layerColor,
        },
      }}
    >
      <Handle
        type="target"
        position={horizontal ? Position.Left : Position.Top}
        isConnectable={isConnectable}
        style={handleStyle}
      />

      <Stack
        direction="row"
        alignItems="center"
        justifyContent="space-between"
        gap={1}
        mb={0.5}
      >
        <Stack
          direction="row"
          alignItems="center"
          gap={0.75}
          sx={{ minWidth: 0 }}
        >
          <Icon name={iconName} size={18} color={statusColor} />
          <Typography
            sx={{ fontWeight: 700, fontSize: 13, color: 'text.primary' }}
            noWrap
          >
            {label || '—'}
          </Typography>
        </Stack>

        {editMode ? (
          <Stack direction="row" alignItems="center" gap={0.25}>
            <Tooltip title="Settings">
              <IconButton
                size="small"
                aria-label={`settings ${nodeId}`}
                onClick={stop(onEditNode)}
                sx={{ p: 0.25 }}
              >
                <Icon name="settings" size={15} />
              </IconButton>
            </Tooltip>
            <Tooltip title="Delete node">
              <IconButton
                size="small"
                aria-label={`delete ${nodeId}`}
                onClick={stop(onDeleteNode)}
                sx={{ p: 0.25, color: 'error.main' }}
              >
                <Icon name="close" size={15} />
              </IconButton>
            </Tooltip>
          </Stack>
        ) : (
          <Stack direction="row" alignItems="center" gap={0.5}>
            <Tooltip title={`Layer: ${layerKey}`}>
              <Box
                component="span"
                sx={{
                  fontSize: 9,
                  fontWeight: 800,
                  letterSpacing: '0.05em',
                  color: layerColor,
                  border: `1px solid ${layerColor}`,
                  borderRadius: 0.75,
                  px: 0.5,
                  lineHeight: 1.7,
                  backgroundColor: t =>
                    t.palette.mode === 'dark'
                      ? `${layerColor}1f`
                      : `${layerColor}14`,
                }}
              >
                {LAYER_LABEL[layerKey] || 'NODE'}
              </Box>
            </Tooltip>
            {snapshotId ? <SnapshotChip snapshotId={snapshotId} /> : null}
            {custom && !snapshotId ? (
              <Typography
                sx={{
                  fontSize: 9,
                  fontWeight: 700,
                  letterSpacing: '0.04em',
                  textTransform: 'uppercase',
                  color: 'primary.main',
                  border: t => `1px solid ${t.palette.primary.main}`,
                  borderRadius: 0.75,
                  px: 0.5,
                  lineHeight: 1.6,
                }}
              >
                custom
              </Typography>
            ) : null}
          </Stack>
        )}
      </Stack>

      <Typography sx={{ fontSize: 11, color: 'text.secondary', mb: 0.5 }} noWrap>
        {(kind || 'node').replace(/_/g, ' ')}
        {rowsPerSec !== undefined ? ` · ${formatThroughput(rowsPerSec)}` : ''}
        {lagSeconds !== undefined
          ? ` · lag ${formatLagSeconds(lagSeconds)}`
          : ''}
      </Typography>

      <Stack
        direction="row"
        justifyContent="space-between"
        alignItems="center"
        gap={1}
      >
        <StatusPill status={status} size="small" />
        <Typography sx={{ fontSize: 10, color: 'text.secondary' }} noWrap>
          {rowCount !== undefined && rowCount !== null
            ? `${formatNumber(rowCount)} rows`
            : ''}
          {lastBatchAt || lastUpdated
            ? ` · ${formatRelativeTime(lastBatchAt || lastUpdated)}`
            : ''}
        </Typography>
      </Stack>

      <Box sx={{ mt: 0.5, height: 36 }}>
        <MetricSparkline
          data={Array.isArray(sparkline) ? sparkline : []}
          color={statusColor}
          height={36}
          width={216}
        />
      </Box>

      <Handle
        type="source"
        position={horizontal ? Position.Right : Position.Bottom}
        isConnectable={isConnectable}
        style={handleStyle}
      />
    </Box>
  )
}

DagFlowNode.propTypes = {
  data: PropTypes.shape({
    label: PropTypes.string,
    kind: PropTypes.string,
    layer: PropTypes.string,
    status: PropTypes.string,
    rowsPerSec: PropTypes.number,
    lagSeconds: PropTypes.number,
    rowCount: PropTypes.number,
    lastBatchAt: PropTypes.string,
    lastUpdated: PropTypes.string,
    snapshotId: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
    sparkline: PropTypes.array,
    custom: PropTypes.bool,
    horizontal: PropTypes.bool,
    dimmed: PropTypes.bool,
    highlighted: PropTypes.bool,
    editMode: PropTypes.bool,
    onEditNode: PropTypes.func,
    onDeleteNode: PropTypes.func,
    nodeId: PropTypes.string,
  }),
  selected: PropTypes.bool,
  isConnectable: PropTypes.bool,
}

export default memo(DagFlowNode)
