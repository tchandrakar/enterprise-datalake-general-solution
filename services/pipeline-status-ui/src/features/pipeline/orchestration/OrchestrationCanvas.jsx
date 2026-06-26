// OrchestrationCanvas — renders the DERIVED orchestration graph on the SAME
// @xyflow/react engine as the Pipeline DAG (ReactFlowDag), but with the typed-
// handle node renderer and compatibility-aware wiring (docs/04 §7.1–§7.2).
//
// It reuses ReactFlowDag verbatim (dagre layout, status overlay, hover-focus,
// minimap, edit affordances) and only overrides the node renderer + the
// connection lifecycle:
//   - onConnectStart records the dragged OUT port → nodes dim incompatible IN
//     handles (the operator cannot drop a Kafka edge onto a silver transformer);
//   - isValidConnection re-checks compatibility with the client port model so a
//     drop is rejected unless same dataKind + matching topic/table identity;
//   - onConnect reports the resolved (sourcePort, targetPort) up so the page can
//     turn it into a capability edit and re-derive.
//
// @xyflow/react is the graph engine (allowed in features/pipeline).

import PropTypes from 'prop-types'
import { useCallback, useMemo, useRef, useState } from 'react'

import ReactFlowDag from '../ReactFlowDag'
import OrchestrationFlowNode from './OrchestrationFlowNode'
import { PORT_DIR, portsCompatible } from './ports'

// Every kind the derived graph emits maps to the typed-handle renderer.
const ORCH_NODE_TYPES = {
  source: OrchestrationFlowNode,
  service: OrchestrationFlowNode,
  topic: OrchestrationFlowNode,
  spark_streaming: OrchestrationFlowNode,
  spark_batch: OrchestrationFlowNode,
  table: OrchestrationFlowNode,
  query: OrchestrationFlowNode,
  custom: OrchestrationFlowNode,
}

export default function OrchestrationCanvas({
  graph = { nodes: [], edges: [] },
  status = { nodes: [] },
  selectedNodeId = null,
  onNodeClick = undefined,
  editMode = false,
  rankdir = 'LR',
  savedPositions = null,
  onPositionsChange = undefined,
  onWire = undefined,
  onNodesDelete = undefined,
  onEditNode = undefined,
  onDeleteNode = undefined,
  fitSignal = 0,
}) {
  // The port currently being dragged from (set on connect-start) so nodes can
  // dim incompatible IN handles. Kept in state for re-render + a ref for the
  // imperative isValidConnection callback.
  const [dragSourcePort, setDragSourcePort] = useState(null)
  const dragRef = useRef(null)

  // Index every port by its handle id for O(1) compatibility lookups.
  const portIndex = useMemo(() => {
    const map = new Map()
    ;(graph?.nodes || []).forEach(n => {
      ;(n.ports || []).forEach(p => map.set(`${n.id}::${p.id}`, p))
    })
    return map
  }, [graph])

  const portFor = useCallback(
    (nodeId, handleId) => portIndex.get(`${nodeId}::${handleId}`),
    [portIndex]
  )

  const onConnectStart = useCallback(
    (_evt, params) => {
      const port = portFor(params.nodeId, params.handleId)
      // Only OUT ports may start an edge (IN handles are targets).
      const src = port && port.direction === PORT_DIR.OUT ? port : null
      dragRef.current = src
      setDragSourcePort(src)
    },
    [portFor]
  )

  const onConnectEnd = useCallback(() => {
    dragRef.current = null
    setDragSourcePort(null)
  }, [])

  // React Flow calls this on hover-over-target during a drag AND on drop. Reject
  // unless the resolved ports are compatible (same dataKind + identity match).
  const isValidConnection = useCallback(
    connection => {
      const out = portFor(connection.source, connection.sourceHandle)
      const inn = portFor(connection.target, connection.targetHandle)
      if (!out || !inn) return false
      return portsCompatible(out, inn)
    },
    [portFor]
  )

  const handleConnect = useCallback(
    params => {
      const out = portFor(params.source, params.sourceHandle)
      const inn = portFor(params.target, params.targetHandle)
      if (out && inn && portsCompatible(out, inn) && onWire) {
        onWire({
          source: params.source,
          target: params.target,
          sourcePort: out,
          targetPort: inn,
        })
      }
      dragRef.current = null
      setDragSourcePort(null)
    },
    [onWire, portFor]
  )

  const extraNodeData = useMemo(
    () => ({ dragSourcePort }),
    [dragSourcePort]
  )

  return (
    <ReactFlowDag
      topology={graph}
      status={status}
      selectedNodeId={selectedNodeId}
      onNodeClick={onNodeClick}
      showMiniMap
      rankdir={rankdir}
      savedPositions={savedPositions}
      editMode={editMode}
      onPositionsChange={onPositionsChange}
      onConnect={handleConnect}
      onConnectStart={onConnectStart}
      onConnectEnd={onConnectEnd}
      isValidConnection={isValidConnection}
      onNodesDelete={onNodesDelete}
      onEditNode={onEditNode}
      onDeleteNode={onDeleteNode}
      fitSignal={fitSignal}
      nodeTypes={ORCH_NODE_TYPES}
      extraNodeData={extraNodeData}
    />
  )
}

OrchestrationCanvas.propTypes = {
  graph: PropTypes.shape({ nodes: PropTypes.array, edges: PropTypes.array }),
  status: PropTypes.shape({ nodes: PropTypes.array }),
  selectedNodeId: PropTypes.string,
  onNodeClick: PropTypes.func,
  editMode: PropTypes.bool,
  rankdir: PropTypes.oneOf(['LR', 'TB']),
  savedPositions: PropTypes.object,
  onPositionsChange: PropTypes.func,
  onWire: PropTypes.func,
  onNodesDelete: PropTypes.func,
  onEditNode: PropTypes.func,
  onDeleteNode: PropTypes.func,
  fitSignal: PropTypes.number,
}
