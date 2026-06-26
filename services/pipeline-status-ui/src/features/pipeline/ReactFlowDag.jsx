import {
  Background,
  BackgroundVariant,
  Controls,
  MarkerType,
  MiniMap,
  ReactFlow,
  ReactFlowProvider,
  addEdge,
  useEdgesState,
  useNodesState,
  useReactFlow,
} from '@xyflow/react'
import dagre from 'dagre'
import PropTypes from 'prop-types'
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'

import { getLayerColor, getStatusColor, useTheme } from '../../components/ui'
import DagFlowNode, { NODE_HEIGHT, NODE_WIDTH } from './DagFlowNode'
import DagFlowEdge from './DagFlowEdge'
import { layerGroupOf } from './topologyOverlay'

/**
 * ReactFlowDag — the interactive pipeline DAG, built on @xyflow/react + dagre.
 *
 * A drop-in replacement for the previous DAGCanvas (same prop surface) with a
 * richer interaction model:
 *
 *   - dagre auto-layout (LR / TB) from the topology + the layout-direction prop,
 *     honoring per-node saved positions (manual drags win over auto-layout);
 *   - a custom MUI-styled node (DagFlowNode) + a custom animated edge
 *     (DagFlowEdge), both colored by the node's pipeline layer;
 *   - HOVER-TO-FOCUS: hovering a node (or edge) spotlights it + its directly
 *     connected neighbors/edges and fades the rest, so an operator can trace a
 *     path through a busy graph — the key "more interactable" upgrade;
 *   - a layer/status-colored MiniMap, dotted Background, and Controls;
 *   - all existing behavior preserved: layer/status filters (the parent passes a
 *     pre-filtered topology), layout toggle (rankdir), node click → drilldown,
 *     position persistence (onPositionsChange), and edit-mode add/insert/delete/
 *     connect/settings.
 *
 * @xyflow/react + dagre are graph engines (allowed in features/pipeline); every
 * visual comes from components/ui + theme.
 */

// One nodeType/edgeType registered per `type` string the canvas emits.
const DEFAULT_NODE_TYPES = {
  source: DagFlowNode,
  service: DagFlowNode,
  topic: DagFlowNode,
  spark_streaming: DagFlowNode,
  spark_batch: DagFlowNode,
  table: DagFlowNode,
  query: DagFlowNode,
  custom: DagFlowNode,
}

const DEFAULT_EDGE_TYPES = {
  flow: DagFlowEdge,
}

// Statuses whose edges should "flow" (animated dash).
const ANIMATED_STATES = new Set([
  'ok',
  'healthy',
  'running',
  'degraded',
  'lagging',
])

function resolveType(kind, nodeTypes) {
  return nodeTypes[kind] ? kind : Object.keys(nodeTypes)[0] || 'service'
}

/**
 * Compute node positions with dagre, honoring `savedPositions` overrides. Always
 * returns handle positions consistent with `direction` so edges attach cleanly.
 */
function layoutWithDagre(rawNodes, rawEdges, direction, savedPositions) {
  const isHorizontal = direction !== 'TB'
  const g = new dagre.graphlib.Graph()
  g.setDefaultEdgeLabel(() => ({}))
  g.setGraph({
    rankdir: isHorizontal ? 'LR' : 'TB',
    nodesep: 52,
    ranksep: 84,
    marginx: 28,
    marginy: 28,
  })

  rawNodes.forEach(n =>
    g.setNode(n.id, { width: NODE_WIDTH, height: NODE_HEIGHT })
  )
  rawEdges.forEach(e => g.setEdge(e.source, e.target))
  dagre.layout(g)

  return rawNodes.map(n => {
    const saved = savedPositions ? savedPositions[n.id] : undefined
    const pos = g.node(n.id)
    const position =
      saved && Number.isFinite(saved.x) && Number.isFinite(saved.y)
        ? { x: saved.x, y: saved.y }
        : { x: pos.x - NODE_WIDTH / 2, y: pos.y - NODE_HEIGHT / 2 }
    return {
      ...n,
      position,
      sourcePosition: isHorizontal ? 'right' : 'bottom',
      targetPosition: isHorizontal ? 'left' : 'top',
    }
  })
}

function ReactFlowDagInner({
  topology = { nodes: [], edges: [] },
  status = { nodes: [] },
  selectedNodeId = null,
  onNodeClick = undefined,
  showMiniMap = true,
  showControls = true,
  rankdir = 'LR',
  savedPositions = null,
  editMode = false,
  onPositionsChange = undefined,
  onConnect = undefined,
  onNodesDelete = undefined,
  onEdgesDelete = undefined,
  onEditNode = undefined,
  onDeleteNode = undefined,
  onInsertOnEdge = undefined,
  fitSignal = 0,
  // --- additive, opt-in overrides (used by the orchestration canvas) -------
  // Custom node/edge renderers (e.g. typed-handle nodes). When omitted the DAG
  // behaves EXACTLY as before for the existing Pipeline page.
  nodeTypes = DEFAULT_NODE_TYPES,
  edgeTypes = DEFAULT_EDGE_TYPES,
  // Connection lifecycle for compatibility-aware wiring.
  onConnectStart = undefined,
  onConnectEnd = undefined,
  isValidConnection = undefined,
  // Extra data merged into every node's `data` (e.g. the active drag's source
  // port so each node can dim/highlight its own incompatible IN handles).
  extraNodeData = undefined,
}) {
  const theme = useTheme()
  const reactFlow = useReactFlow()
  const isHorizontal = rankdir !== 'TB'

  // The id of the node/edge the operator is hovering. Drives the focus spotlight.
  const [focusNodeId, setFocusNodeId] = useState(null)

  const statusById = useMemo(() => {
    const map = new Map()
    ;(status?.nodes || []).forEach(n => map.set(n.id, n))
    return map
  }, [status])

  // Adjacency: for a focused node, which nodes + edges belong to its path.
  const adjacency = useMemo(() => {
    const neighbors = new Map() // nodeId -> Set(nodeId)
    const incident = new Map() // nodeId -> Set(edgeId)
    ;(topology?.nodes || []).forEach(n => {
      neighbors.set(n.id, new Set([n.id]))
      incident.set(n.id, new Set())
    })
    ;(topology?.edges || []).forEach(e => {
      if (neighbors.has(e.source)) neighbors.get(e.source).add(e.target)
      if (neighbors.has(e.target)) neighbors.get(e.target).add(e.source)
      if (incident.has(e.source)) incident.get(e.source).add(e.id)
      if (incident.has(e.target)) incident.get(e.target).add(e.id)
    })
    return { neighbors, incident }
  }, [topology])

  // The focus set: the hovered node + its direct neighbors (or null = no focus).
  const focusSet = useMemo(() => {
    if (!focusNodeId) return null
    return adjacency.neighbors.get(focusNodeId) || new Set([focusNodeId])
  }, [focusNodeId, adjacency])

  const focusEdges = useMemo(() => {
    if (!focusNodeId) return null
    return adjacency.incident.get(focusNodeId) || new Set()
  }, [focusNodeId, adjacency])

  // Build laid-out nodes/edges from props (status + focus flow in here too).
  const computed = useMemo(() => {
    const baseNodes = (topology?.nodes || []).map(n => {
      const live = statusById.get(n.id) || {}
      const inFocus = !focusSet || focusSet.has(n.id)
      return {
        id: n.id,
        type: resolveType(n.kind, nodeTypes),
        data: {
          ...n,
          ...live,
          ...(extraNodeData || {}),
          nodeId: n.id,
          horizontal: isHorizontal,
          dimmed: !inFocus,
          highlighted: !!focusNodeId && inFocus,
          editMode,
          onEditNode,
          onDeleteNode,
        },
        position: { x: 0, y: 0 },
        selected: n.id === selectedNodeId,
        connectable: editMode,
        deletable: editMode,
      }
    })

    const baseEdges = (topology?.edges || []).map(e => {
      const upstream = statusById.get(e.source) || {}
      const srcNode = (topology?.nodes || []).find(n => n.id === e.source)
      const color = getLayerColor(theme, layerGroupOf(srcNode || {}))
      const animated = ANIMATED_STATES.has(
        (upstream.status || '').toString().trim().toLowerCase()
      )
      const focused = !!focusEdges && focusEdges.has(e.id)
      const dimmed = !!focusEdges && !focused
      // Typing-violation / override edges render red-dashed with a rule tooltip
      // (R15) — color overrides the layer color so the violation is unmissable.
      const violation = !!e.typingViolation
      const edgeColor = violation ? theme.palette.error.main : color
      return {
        id: e.id,
        source: e.source,
        target: e.target,
        type: 'flow',
        animated: animated && !dimmed && !violation,
        deletable: editMode,
        data: {
          editMode,
          onInsertOnEdge,
          color: edgeColor,
          focused,
          dimmed,
          violation,
          violatedRule: e.violatedRule,
          dataKind: e.dataKind,
        },
        markerEnd: { type: MarkerType.ArrowClosed, color: edgeColor },
      }
    })

    const laidOut = layoutWithDagre(
      baseNodes,
      baseEdges,
      rankdir,
      savedPositions
    )
    return { nodes: laidOut, edges: baseEdges }
  }, [
    topology,
    statusById,
    selectedNodeId,
    theme,
    rankdir,
    isHorizontal,
    savedPositions,
    editMode,
    onEditNode,
    onDeleteNode,
    onInsertOnEdge,
    focusSet,
    focusEdges,
    focusNodeId,
    nodeTypes,
    extraNodeData,
  ])

  const [nodes, setNodes, onNodesChange] = useNodesState(computed.nodes)
  const [edges, setEdges, onEdgesChange] = useEdgesState(computed.edges)

  // Structural signature — only re-seed xyflow's internal state (which resets
  // positions) when topology identity, layout direction, saved positions,
  // selection, or edit mode change. Status polling + focus must NOT move nodes.
  const structureSig = useMemo(
    () =>
      JSON.stringify({
        n: (topology?.nodes || []).map(n => `${n.id}:${n.kind}:${n.label}`),
        e: (topology?.edges || []).map(e => e.id),
        rankdir,
        sel: selectedNodeId,
        edit: editMode,
        pos: savedPositions || {},
      }),
    [topology, rankdir, selectedNodeId, editMode, savedPositions]
  )
  const lastSig = useRef(null)
  useEffect(() => {
    if (lastSig.current !== structureSig) {
      lastSig.current = structureSig
      setNodes(computed.nodes)
      setEdges(computed.edges)
    }
  }, [structureSig, computed, setNodes, setEdges])

  // Live overlay — patch node `data` + edge styling each render WITHOUT moving
  // nodes, so status colors/metrics + focus states stay fresh while positions
  // (incl. mid-drag) are preserved.
  useEffect(() => {
    setNodes(prev =>
      prev.map(n => {
        const src = computed.nodes.find(c => c.id === n.id)
        return src ? { ...n, data: src.data, selected: src.selected } : n
      })
    )
    setEdges(prev =>
      prev.map(e => {
        const src = computed.edges.find(c => c.id === e.id)
        return src
          ? {
              ...e,
              animated: src.animated,
              data: src.data,
              markerEnd: src.markerEnd,
            }
          : e
      })
    )
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [computed])

  // Imperative fit-view when the parent bumps fitSignal.
  const firstFit = useRef(true)
  useEffect(() => {
    if (firstFit.current) {
      firstFit.current = false
      return
    }
    reactFlow.fitView({ padding: 0.15, duration: 350 })
  }, [fitSignal, reactFlow])

  const handleNodeClick = useCallback(
    (_evt, node) => onNodeClick && onNodeClick(node.id),
    [onNodeClick]
  )

  // Hover-to-focus: spotlight a node + its neighbors. Also fires for edges
  // (focus the edge's source so the whole hop lights up).
  const handleNodeMouseEnter = useCallback(
    (_evt, node) => setFocusNodeId(node.id),
    []
  )
  const handleEdgeMouseEnter = useCallback(
    (_evt, edge) => setFocusNodeId(edge.source),
    []
  )
  const clearFocus = useCallback(() => setFocusNodeId(null), [])

  const handleNodeDragStop = useCallback(() => {
    if (!onPositionsChange) return
    const map = {}
    reactFlow.getNodes().forEach(n => {
      map[n.id] = { x: Math.round(n.position.x), y: Math.round(n.position.y) }
    })
    onPositionsChange(map)
  }, [onPositionsChange, reactFlow])

  const handleConnect = useCallback(
    params => {
      setEdges(eds =>
        addEdge({ ...params, type: 'flow', deletable: true }, eds)
      )
      if (onConnect) onConnect(params)
    },
    [onConnect, setEdges]
  )

  const minimapColor = useCallback(
    n => {
      const live = statusById.get(n.id) || {}
      // Color the minimap by status when known (so failures pop), else by layer.
      if (live.status) return getStatusColor(theme, live.status)
      const srcNode = (topology?.nodes || []).find(x => x.id === n.id)
      return getLayerColor(theme, layerGroupOf(srcNode || {}))
    },
    [statusById, theme, topology]
  )

  return (
    <ReactFlow
      nodes={nodes}
      edges={edges}
      nodeTypes={nodeTypes}
      edgeTypes={edgeTypes}
      onNodesChange={onNodesChange}
      onEdgesChange={onEdgesChange}
      fitView
      fitViewOptions={{ padding: 0.15 }}
      onNodeClick={handleNodeClick}
      onNodeMouseEnter={handleNodeMouseEnter}
      onNodeMouseLeave={clearFocus}
      onEdgeMouseEnter={handleEdgeMouseEnter}
      onEdgeMouseLeave={clearFocus}
      onPaneClick={clearFocus}
      onNodeDragStop={handleNodeDragStop}
      onConnect={handleConnect}
      onConnectStart={onConnectStart}
      onConnectEnd={onConnectEnd}
      isValidConnection={isValidConnection}
      onNodesDelete={onNodesDelete}
      onEdgesDelete={onEdgesDelete}
      nodesDraggable
      nodesConnectable={editMode}
      elementsSelectable
      deleteKeyCode={editMode ? ['Backspace', 'Delete'] : null}
      proOptions={{ hideAttribution: true }}
      defaultEdgeOptions={{ type: 'flow' }}
      panOnScroll
      zoomOnScroll
      minZoom={0.25}
      maxZoom={1.75}
    >
      <Background
        variant={BackgroundVariant.Dots}
        gap={18}
        size={1}
        color={theme.palette.divider}
      />
      {showControls ? (
        <Controls
          position="bottom-right"
          showInteractive={false}
          showZoom
          showFitView
        />
      ) : null}
      {showMiniMap ? (
        <MiniMap
          position="bottom-left"
          maskColor={
            theme.palette.mode === 'dark'
              ? 'rgba(14,17,22,0.55)'
              : 'rgba(42,106,241,0.08)'
          }
          style={{
            backgroundColor: theme.palette.background.paper,
            border: `1px solid ${theme.palette.divider}`,
            borderRadius: 8,
          }}
          nodeStrokeWidth={2}
          nodeBorderRadius={6}
          pannable
          zoomable
          nodeColor={minimapColor}
        />
      ) : null}
    </ReactFlow>
  )
}

ReactFlowDagInner.propTypes = {
  topology: PropTypes.shape({ nodes: PropTypes.array, edges: PropTypes.array }),
  status: PropTypes.shape({ nodes: PropTypes.array }),
  selectedNodeId: PropTypes.string,
  onNodeClick: PropTypes.func,
  showMiniMap: PropTypes.bool,
  showControls: PropTypes.bool,
  rankdir: PropTypes.oneOf(['LR', 'TB']),
  savedPositions: PropTypes.object,
  editMode: PropTypes.bool,
  onPositionsChange: PropTypes.func,
  onConnect: PropTypes.func,
  onNodesDelete: PropTypes.func,
  onEdgesDelete: PropTypes.func,
  onEditNode: PropTypes.func,
  onDeleteNode: PropTypes.func,
  onInsertOnEdge: PropTypes.func,
  fitSignal: PropTypes.number,
  nodeTypes: PropTypes.object,
  edgeTypes: PropTypes.object,
  onConnectStart: PropTypes.func,
  onConnectEnd: PropTypes.func,
  isValidConnection: PropTypes.func,
  extraNodeData: PropTypes.object,
}

export default function ReactFlowDag(props) {
  return (
    <ReactFlowProvider>
      {/* eslint-disable-next-line react/jsx-props-no-spreading */}
      <ReactFlowDagInner {...props} />
    </ReactFlowProvider>
  )
}

ReactFlowDag.propTypes = ReactFlowDagInner.propTypes
