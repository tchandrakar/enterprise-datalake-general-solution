// DagFlowEdge — the React Flow custom edge for the interactive pipeline DAG.
//
// Upgrades over the old InsertableEdge:
//   - colored by the SOURCE node's layer (data.color), not just status,
//   - a "focus" model: edges on the hovered/selected path are thickened +
//     drawn on top; off-path edges fade (data.dimmed),
//   - keeps the edit-mode "+" affordance (data.editMode + data.onInsertOnEdge)
//     that splices a node onto the edge,
//   - a hover hit-area (an invisible fat stroke) so the thin line is easy to
//     hover/click — this is what makes edge interactions feel responsive.
//
// @xyflow/react is the graph engine (allowed in features/pipeline); button
// visuals come from the theme via components/ui.

import {
  BaseEdge,
  EdgeLabelRenderer,
  getBezierPath,
} from '@xyflow/react'
import PropTypes from 'prop-types'

import { useTheme } from '../../components/ui'

export default function DagFlowEdge({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  markerEnd,
  selected = false,
  style = {},
  data = {},
}) {
  const theme = useTheme()
  const [edgePath, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
  })

  const editMode = !!data.editMode
  const onInsert = data.onInsertOnEdge
  const dimmed = !!data.dimmed
  const focused = !!data.focused || selected
  const color = data.color || theme.palette.brand?.gray || '#A5A5A5'
  // R15: WARN/override edges render red-dashed with a rule tooltip — visible,
  // never silently a normal edge. `violation`/`violatedRule` are set by the
  // orchestration canvas only; the existing Pipeline DAG never passes them, so
  // its edges look exactly as before.
  const violation = !!data.violation
  const ruleTip = data.violatedRule
    ? `Typing override (${data.violatedRule}) — this edge violates a wiring rule`
    : 'Typing override — this edge violates a wiring rule'

  const strokeWidth = focused ? 2.75 : 1.6

  return (
    <>
      {/* Wide, invisible hit-area so the thin edge is easy to hover/click. */}
      <path
        d={edgePath}
        fill="none"
        stroke="transparent"
        strokeWidth={18}
        style={{ pointerEvents: 'stroke' }}
      >
        {violation ? <title>{ruleTip}</title> : null}
      </path>
      <BaseEdge
        id={id}
        path={edgePath}
        markerEnd={markerEnd}
        style={{
          ...style,
          stroke: color,
          strokeWidth,
          strokeDasharray: violation ? '6 4' : undefined,
          opacity: dimmed ? 0.18 : 1,
          transition: 'opacity 140ms ease, stroke-width 140ms ease',
          filter: focused ? `drop-shadow(0 0 4px ${color}66)` : 'none',
        }}
      />
      {editMode ? (
        <EdgeLabelRenderer>
          <button
            type="button"
            title="Insert node here"
            aria-label={`insert node on edge ${id}`}
            onClick={evt => {
              evt.stopPropagation()
              if (onInsert) onInsert(id)
            }}
            style={{
              position: 'absolute',
              transform: `translate(-50%, -50%) translate(${labelX}px, ${labelY}px)`,
              pointerEvents: 'all',
              width: 22,
              height: 22,
              borderRadius: '50%',
              border: `1px solid ${theme.palette.primary.main}`,
              background: theme.palette.background.paper,
              color: theme.palette.primary.main,
              fontSize: 16,
              lineHeight: '18px',
              fontWeight: 700,
              cursor: 'pointer',
              boxShadow: '0 1px 4px rgba(20,30,50,0.18)',
              display: 'flex',
              alignItems: 'center',
              justifyContent: 'center',
              padding: 0,
            }}
          >
            +
          </button>
        </EdgeLabelRenderer>
      ) : null}
    </>
  )
}

DagFlowEdge.propTypes = {
  id: PropTypes.string.isRequired,
  sourceX: PropTypes.number.isRequired,
  sourceY: PropTypes.number.isRequired,
  targetX: PropTypes.number.isRequired,
  targetY: PropTypes.number.isRequired,
  sourcePosition: PropTypes.string,
  targetPosition: PropTypes.string,
  markerEnd: PropTypes.string,
  selected: PropTypes.bool,
  style: PropTypes.object,
  data: PropTypes.object,
}
