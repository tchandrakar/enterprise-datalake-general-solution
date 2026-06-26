// OrchestrationFlowNode — a React Flow custom node that renders ONE TYPED
// CONNECTION HANDLE PER DECLARED PORT (docs/04 §7.1). This is where the
// structural Kafka invariant becomes VISIBLE:
//
//   - OUT ports (emits/writes) render as handles on the RIGHT.
//   - IN ports (consumes/reads) render as handles on the LEFT.
//   - KAFKA handles are one color, TABLE handles another (color-coded by kind).
//   - A component with empty emitsTopics has NO kafka-out port → NO kafka-out
//     handle is drawn. The operator literally cannot start a Kafka edge from a
//     non-emitter, so "a non-emitting service sitting behind a Kafka topic" is
//     unconstructable, not merely rejected.
//
// During a drag (data.dragSourcePort set by the canvas), IN handles that are
// INCOMPATIBLE with the dragged OUT port are dimmed + made non-interactive, so
// an operator cannot drop a Kafka edge onto a silver transformer.
//
// @xyflow/react is the graph engine (allowed in features/pipeline); all visuals
// come from components/ui + theme — no direct @mui import.

import { Handle, Position } from '@xyflow/react'
import PropTypes from 'prop-types'
import { memo } from 'react'

import {
  Box,
  Icon,
  IconButton,
  StatusPill,
  Stack,
  Tooltip,
  Typography,
  getLayerColor,
  getStatusColor,
  useTheme,
} from '../../../components/ui'
import { layerGroupOf } from '../topologyOverlay'
import { DATA_KIND, PORT_DIR, portsCompatible } from './ports'

export const ORCH_NODE_WIDTH = 240

const KIND_ICON = {
  source: 'source',
  service: 'service',
  topic: 'topic',
  spark_streaming: 'spark_streaming',
  spark_batch: 'spark_batch',
  table: 'table',
  query: 'trino',
}

/** Color a handle by its transport kind so KAFKA vs TABLE is read at a glance. */
function handleColorFor(theme, dataKind) {
  if (dataKind === DATA_KIND.KAFKA) return theme.palette.brand?.amber || '#E8A33D'
  return theme.palette.brand?.indigo || '#5A6ACF'
}

/**
 * Lay handles out evenly down a side. A single port sits at 50%; N ports spread
 * across (i+1)/(N+1) so they never overlap regardless of count.
 */
function offsetFor(index, count) {
  return `${((index + 1) / (count + 1)) * 100}%`
}

function PortHandle({ port, side, index, count, dragSourcePort }) {
  const theme = useTheme()
  const color = handleColorFor(theme, port.dataKind)
  const isOut = port.direction === PORT_DIR.OUT

  // While dragging from an OUT port, dim IN handles that can't accept it.
  const dragging = !!dragSourcePort
  const compatible =
    !dragging || isOut || portsCompatible(dragSourcePort, port)
  const dimmed = dragging && !isOut && !compatible

  const label =
    `${port.dataKind} ${port.direction}` +
    (port.matchKind === 'pattern' ? ` (pattern)` : '') +
    ` · ${port.identity}`

  return (
    <Tooltip title={label} placement={isOut ? 'right' : 'left'} arrow>
      <Handle
        id={port.id}
        type={isOut ? 'source' : 'target'}
        position={side === 'right' ? Position.Right : Position.Left}
        isConnectable={!dimmed}
        style={{
          top: offsetFor(index, count),
          background: color,
          width: 12,
          height: 12,
          border: `2px solid ${theme.palette.background.paper}`,
          opacity: dimmed ? 0.22 : 1,
          // A diamond for KAFKA, a circle for TABLE — a second, shape cue.
          borderRadius: port.dataKind === DATA_KIND.KAFKA ? 2 : '50%',
          transform:
            port.dataKind === DATA_KIND.KAFKA
              ? `${side === 'right' ? 'translate(50%,-50%)' : 'translate(-50%,-50%)'} rotate(45deg)`
              : undefined,
          transition: 'opacity 120ms ease',
          cursor: dimmed ? 'not-allowed' : 'crosshair',
        }}
      />
    </Tooltip>
  )
}
PortHandle.propTypes = {
  port: PropTypes.object.isRequired,
  side: PropTypes.oneOf(['left', 'right']).isRequired,
  index: PropTypes.number.isRequired,
  count: PropTypes.number.isRequired,
  dragSourcePort: PropTypes.object,
}

function OrchestrationFlowNode({
  data = {},
  selected = false,
  isConnectable = false,
}) {
  const theme = useTheme()
  const {
    label,
    kind,
    status,
    ports = [],
    channel = false,
    dimmed = false,
    highlighted = false,
    editMode,
    onEditNode,
    onDeleteNode,
    nodeId,
    dragSourcePort,
  } = data || {}

  const statusColor = getStatusColor(theme, status)
  const layerKey = layerGroupOf({ layer: data.layer })
  const layerColor = getLayerColor(theme, layerKey)
  const iconName = data.icon || KIND_ICON[kind] || (channel ? 'topic' : 'circle')

  const ringColor = selected ? theme.palette.primary.main : layerColor
  const raised = selected || highlighted

  const outPorts = ports.filter(p => p.direction === PORT_DIR.OUT)
  const inPorts = ports.filter(p => p.direction === PORT_DIR.IN)

  const stop = fn => evt => {
    evt.stopPropagation()
    if (fn) fn(nodeId)
  }

  return (
    <Box
      sx={{
        position: 'relative',
        width: ORCH_NODE_WIDTH,
        backgroundColor: 'background.paper',
        border: theme1 =>
          `${raised ? 2 : 1}px solid ${raised ? ringColor : theme1.palette.divider}`,
        borderRadius: 1.5,
        boxShadow: raised
          ? `0 8px 22px 0 ${ringColor}33`
          : '0 1px 2px rgba(20, 30, 50, 0.06)',
        overflow: 'visible',
        pl: 1.5,
        pr: 1.25,
        py: 1.1,
        cursor: 'pointer',
        opacity: dimmed ? 0.32 : 1,
        filter: dimmed ? 'saturate(0.6)' : 'none',
        transition: 'box-shadow 140ms ease, border-color 140ms ease, opacity 140ms ease',
        '&:hover': { borderColor: ringColor },
        '&::before': {
          content: '""',
          position: 'absolute',
          left: 0,
          top: 0,
          bottom: 0,
          width: 4,
          borderTopLeftRadius: 6,
          borderBottomLeftRadius: 6,
          backgroundColor: layerColor,
        },
      }}
    >
      {/* IN handles (left) — one per consume/read port. Channels show a single
          generic target so derived legs land somewhere; components show typed
          ports so the operator wires by capability. */}
      {channel ? (
        <Handle
          type="target"
          position={Position.Left}
          isConnectable={isConnectable}
          style={{
            background: handleColorFor(theme, data.dataKind),
            width: 10,
            height: 10,
            border: `2px solid ${theme.palette.background.paper}`,
          }}
        />
      ) : (
        inPorts.map((p, i) => (
          <PortHandle
            key={p.id}
            port={p}
            side="left"
            index={i}
            count={inPorts.length}
            dragSourcePort={dragSourcePort}
          />
        ))
      )}

      <Stack direction="row" alignItems="center" justifyContent="space-between" gap={1}>
        <Stack direction="row" alignItems="center" gap={0.75} sx={{ minWidth: 0 }}>
          <Icon name={iconName} size={17} color={statusColor} />
          <Typography sx={{ fontWeight: 700, fontSize: 12.5 }} noWrap>
            {label || '—'}
          </Typography>
        </Stack>
        {editMode && !channel ? (
          <Stack direction="row" alignItems="center" gap={0.25}>
            <Tooltip title="Settings">
              <IconButton
                size="small"
                aria-label={`settings ${nodeId}`}
                onClick={stop(onEditNode)}
                sx={{ p: 0.25 }}
              >
                <Icon name="settings" size={14} />
              </IconButton>
            </Tooltip>
            <Tooltip title="Delete component">
              <IconButton
                size="small"
                aria-label={`delete ${nodeId}`}
                onClick={stop(onDeleteNode)}
                sx={{ p: 0.25, color: 'error.main' }}
              >
                <Icon name="close" size={14} />
              </IconButton>
            </Tooltip>
          </Stack>
        ) : null}
      </Stack>

      <Typography sx={{ fontSize: 10.5, color: 'text.secondary', mt: 0.25 }} noWrap>
        {(kind || (channel ? 'channel' : 'component')).replace(/_/g, ' ')}
      </Typography>

      <Stack direction="row" alignItems="center" justifyContent="space-between" sx={{ mt: 0.5 }}>
        <StatusPill status={status} size="small" />
        {/* Port counts make the structural invariant legible at a glance:
            an emitter shows a kafka-out count; a non-emitter shows none. */}
        <Stack direction="row" gap={0.5}>
          {inPorts.length ? (
            <Tooltip title={`${inPorts.length} input port(s)`}>
              <Box
                component="span"
                sx={{ fontSize: 9, fontWeight: 700, color: 'text.secondary' }}
              >
                IN {inPorts.length}
              </Box>
            </Tooltip>
          ) : null}
          {outPorts.length ? (
            <Tooltip title={`${outPorts.length} output port(s)`}>
              <Box
                component="span"
                sx={{ fontSize: 9, fontWeight: 700, color: 'text.secondary' }}
              >
                OUT {outPorts.length}
              </Box>
            </Tooltip>
          ) : null}
        </Stack>
      </Stack>

      {/* OUT handles (right) — one per emit/write port. */}
      {channel ? (
        <Handle
          type="source"
          position={Position.Right}
          isConnectable={isConnectable}
          style={{
            background: handleColorFor(theme, data.dataKind),
            width: 10,
            height: 10,
            border: `2px solid ${theme.palette.background.paper}`,
          }}
        />
      ) : (
        outPorts.map((p, i) => (
          <PortHandle
            key={p.id}
            port={p}
            side="right"
            index={i}
            count={outPorts.length}
            dragSourcePort={dragSourcePort}
          />
        ))
      )}
    </Box>
  )
}

OrchestrationFlowNode.propTypes = {
  data: PropTypes.shape({
    label: PropTypes.string,
    kind: PropTypes.string,
    layer: PropTypes.string,
    status: PropTypes.string,
    icon: PropTypes.string,
    ports: PropTypes.array,
    channel: PropTypes.bool,
    dataKind: PropTypes.string,
    dimmed: PropTypes.bool,
    highlighted: PropTypes.bool,
    editMode: PropTypes.bool,
    onEditNode: PropTypes.func,
    onDeleteNode: PropTypes.func,
    nodeId: PropTypes.string,
    dragSourcePort: PropTypes.object,
  }),
  selected: PropTypes.bool,
  isConnectable: PropTypes.bool,
}

export default memo(OrchestrationFlowNode)
