// Pipeline "Customize DAG" — topology overlay merge + editor vocabulary.
//
// The base topology (GET /api/v1/pipeline/topology) is read-only. The operator's
// edits live in a server-persisted overlay; this module merges the two into the
// EFFECTIVE DAG the canvas renders. Live status still binds to base nodes by id
// (added nodes simply have no live status). Pure data — no design imports.

// ---------------------------------------------------------------------------
// Layer groups — fold the fine-grained topology `layer` values into the five
// show/hide buckets the control bar exposes (producer/kafka, bronze, silver,
// gold, trino). Anything unmapped falls into 'other' so it is never silently
// hidden.
// ---------------------------------------------------------------------------

export const LAYER_GROUPS = [
  {
    key: 'producer',
    label: 'Producer / Kafka',
    layers: ['source', 'ingest', 'kafka'],
  },
  { key: 'bronze', label: 'Bronze', layers: ['spark_ingest', 'bronze'] },
  { key: 'silver', label: 'Silver', layers: ['spark_transform', 'silver'] },
  { key: 'gold', label: 'Gold', layers: ['spark_aggregate', 'gold'] },
  { key: 'trino', label: 'Trino', layers: ['query'] },
]

const LAYER_TO_GROUP = (() => {
  const m = {}
  LAYER_GROUPS.forEach(g => g.layers.forEach(l => (m[l] = g.key)))
  return m
})()

/** Group key for a node's layer (defaults to 'other' for unmapped layers). */
export function layerGroupOf(node) {
  return LAYER_TO_GROUP[node?.layer] || 'other'
}

// ---------------------------------------------------------------------------
// Add-node palette — the editor's drop choices. Each maps to a topology `kind`
// (so PipelineNode picks the right icon) and a default layer group.
// ---------------------------------------------------------------------------

// Each entry carries both the coarse `kind` (icon picker) and the fine-grained
// `type` (→ nodeTypeConfig: settings + drilldown). Grouped producer → trino.
export const NODE_PALETTE = [
  {
    key: 'producer',
    label: 'Producer',
    kind: 'service',
    type: 'producer',
    layer: 'ingest',
    icon: 'service',
  },
  {
    key: 'kafka_topic',
    label: 'Kafka topic',
    kind: 'topic',
    type: 'kafka_topic',
    layer: 'kafka',
    icon: 'topic',
  },
  {
    key: 'bronze_ingestor',
    label: 'Bronze ingestor (Spark)',
    kind: 'spark_streaming',
    type: 'bronze_ingestor',
    layer: 'spark_ingest',
    icon: 'spark_streaming',
  },
  {
    key: 'bronze_table',
    label: 'Bronze table',
    kind: 'table',
    type: 'bronze_table',
    layer: 'bronze',
    icon: 'table',
  },
  {
    key: 'silver_transformer',
    label: 'Silver transformer (Spark)',
    kind: 'spark_streaming',
    type: 'silver_transformer',
    layer: 'spark_transform',
    icon: 'spark_streaming',
  },
  {
    key: 'silver_table',
    label: 'Silver table',
    kind: 'table',
    type: 'silver_table',
    layer: 'silver',
    icon: 'table',
  },
  {
    key: 'gold_transformer',
    label: 'Gold transformer (Spark)',
    kind: 'spark_streaming',
    type: 'gold_transformer',
    layer: 'spark_aggregate',
    icon: 'spark_streaming',
  },
  {
    key: 'gold_table',
    label: 'Gold table',
    kind: 'table',
    type: 'gold_table',
    layer: 'gold',
    icon: 'table',
  },
  {
    key: 'trino',
    label: 'Trino',
    kind: 'query',
    type: 'trino',
    layer: 'query',
    icon: 'trino',
  },
  {
    key: 'custom',
    label: 'Custom',
    kind: 'service',
    type: 'custom',
    layer: 'other',
    icon: 'service',
  },
]

const PALETTE_BY_KEY = NODE_PALETTE.reduce(
  (acc, p) => ({ ...acc, [p.key]: p }),
  {}
)

/** Build an overlay node from a palette choice + a user-chosen id/label. */
export function makePaletteNode(paletteKey, id, label) {
  const spec = PALETTE_BY_KEY[paletteKey] || PALETTE_BY_KEY.custom
  return {
    id,
    label: label || id,
    kind: spec.kind,
    type: spec.type, // fine-grained type → nodeTypeConfig (settings + drilldown)
    layer: spec.layer,
    icon: spec.icon,
    meta: {}, // per-node settings (spark trigger interval, checkpoint, …)
    custom: true, // marks UI-added nodes (no live status binding)
  }
}

// ---------------------------------------------------------------------------
// Overlay shape + merge
// ---------------------------------------------------------------------------

export function emptyOverlay() {
  return {
    addedNodes: [],
    removedNodeIds: [],
    renamed: {},
    addedEdges: [],
    removedEdgeIds: [],
  }
}

/** Defensive normalize — guarantees all five collections exist with the right type. */
export function normalizeOverlayShape(o) {
  return {
    addedNodes: Array.isArray(o?.addedNodes) ? o.addedNodes : [],
    removedNodeIds: Array.isArray(o?.removedNodeIds) ? o.removedNodeIds : [],
    renamed: o?.renamed && typeof o.renamed === 'object' ? o.renamed : {},
    addedEdges: Array.isArray(o?.addedEdges) ? o.addedEdges : [],
    removedEdgeIds: Array.isArray(o?.removedEdgeIds) ? o.removedEdgeIds : [],
  }
}

/** Canonical overlay payload (sorted) for equality checks — ignores updatedAt. */
export function overlayPayload(o) {
  const n = normalizeOverlayShape(o)
  const sortById = arr =>
    [...arr].sort((a, b) => String(a.id).localeCompare(String(b.id)))
  return JSON.stringify({
    addedNodes: sortById(n.addedNodes),
    removedNodeIds: [...n.removedNodeIds].sort(),
    renamed: Object.keys(n.renamed)
      .sort()
      .reduce((acc, k) => ({ ...acc, [k]: n.renamed[k] }), {}),
    addedEdges: sortById(n.addedEdges),
    removedEdgeIds: [...n.removedEdgeIds].sort(),
  })
}

/** True when two overlays describe the same customization (updatedAt aside). */
export function overlaysEqual(a, b) {
  return overlayPayload(a) === overlayPayload(b)
}

/** True when the overlay carries no customization. */
export function isOverlayEmpty(o) {
  const n = normalizeOverlayShape(o)
  return (
    n.addedNodes.length === 0 &&
    n.removedNodeIds.length === 0 &&
    Object.keys(n.renamed).length === 0 &&
    n.addedEdges.length === 0 &&
    n.removedEdgeIds.length === 0
  )
}

/**
 * Merge a saved overlay onto the base topology → effective { nodes, edges }.
 *
 * Order of operations:
 *   1. start from base nodes/edges
 *   2. append addedNodes / addedEdges (added wins on id collision)
 *   3. drop removedNodeIds (and any edge touching a removed node)
 *   4. drop removedEdgeIds
 *   5. apply renamed{id: label}
 */
export function mergeOverlay(base, overlay) {
  const o = normalizeOverlayShape(overlay)
  const baseNodes = base?.nodes || []
  const baseEdges = base?.edges || []

  // (1)+(2) nodes — added nodes override a base node sharing the same id.
  const nodeById = new Map()
  baseNodes.forEach(n => nodeById.set(n.id, n))
  o.addedNodes.forEach(n => {
    if (!n || !n.id) return
    nodeById.set(n.id, { ...n, custom: true })
  })

  // (3) remove nodes
  const removedNodes = new Set(o.removedNodeIds)
  removedNodes.forEach(id => nodeById.delete(id))

  // (5) rename surviving nodes
  const renamed = o.renamed || {}
  const nodes = Array.from(nodeById.values()).map(n =>
    Object.prototype.hasOwnProperty.call(renamed, n.id)
      ? { ...n, label: renamed[n.id] }
      : n
  )

  // edges — added override base by id, drop edges touching removed nodes or in
  // removedEdgeIds, and drop dangling edges (endpoint no longer present).
  const present = new Set(nodes.map(n => n.id))
  const edgeById = new Map()
  baseEdges.forEach(e => edgeById.set(e.id, e))
  o.addedEdges.forEach(e => {
    if (!e || !e.id) return
    edgeById.set(e.id, { ...e, custom: true })
  })
  const removedEdges = new Set(o.removedEdgeIds)
  const edges = Array.from(edgeById.values()).filter(
    e =>
      !removedEdges.has(e.id) &&
      !removedNodes.has(e.source) &&
      !removedNodes.has(e.target) &&
      present.has(e.source) &&
      present.has(e.target)
  )

  return { ...base, nodes, edges }
}

/**
 * Filter the effective DAG for display:
 *   - drop nodes whose layer-group is hidden;
 *   - when statusFilter is non-empty, drop *base* nodes whose live status isn't
 *     in the allow-list (custom/added nodes have no live status, so they always
 *     survive the status filter);
 *   - drop edges whose endpoints were filtered out.
 *
 * `statusOf(nodeId)` returns the normalized status token (or undefined). Passing
 * it in keeps this module free of the StatusPill/theme design layer.
 */
export function filterEffective(
  effective,
  { hiddenLayers, statusFilter, statusOf }
) {
  const hidden = new Set(hiddenLayers || [])
  const allow = new Set(statusFilter || [])
  const useStatus = allow.size > 0

  const nodes = (effective?.nodes || []).filter(n => {
    if (hidden.has(layerGroupOf(n))) return false
    if (useStatus && !n.custom) {
      const st = statusOf ? statusOf(n.id) : undefined
      if (!st || !allow.has(st)) return false
    }
    return true
  })

  const present = new Set(nodes.map(n => n.id))
  const edges = (effective?.edges || []).filter(
    e => present.has(e.source) && present.has(e.target)
  )
  return { ...effective, nodes, edges }
}

// ---------------------------------------------------------------------------
// Overlay edit operations — pure (overlay, …) -> overlay transforms used by the
// editor. Each returns a NEW overlay so React state updates stay immutable.
// `baseTopology` is consulted to decide whether an id refers to a base node/edge
// (→ record a removal) or an added one (→ just drop it from the added list).
// ---------------------------------------------------------------------------

function baseNodeIds(base) {
  return new Set((base?.nodes || []).map(n => n.id))
}
function baseEdgeIds(base) {
  return new Set((base?.edges || []).map(e => e.id))
}

/** Append a palette-built node to the overlay. */
export function overlayAddNode(overlay, node) {
  const o = normalizeOverlayShape(overlay)
  return { ...o, addedNodes: [...o.addedNodes, node] }
}

/** Remove a node by id (+ any overlay edges touching it, + its rename). */
export function overlayRemoveNode(overlay, base, nodeId) {
  const o = normalizeOverlayShape(overlay)
  const wasAdded = o.addedNodes.some(n => n.id === nodeId)
  const addedNodes = o.addedNodes.filter(n => n.id !== nodeId)
  const removedNodeIds =
    wasAdded || !baseNodeIds(base).has(nodeId)
      ? o.removedNodeIds.filter(id => id !== nodeId)
      : Array.from(new Set([...o.removedNodeIds, nodeId]))
  const addedEdges = o.addedEdges.filter(
    e => e.source !== nodeId && e.target !== nodeId
  )
  const renamed = { ...o.renamed }
  delete renamed[nodeId]
  return { ...o, addedNodes, removedNodeIds, addedEdges, renamed }
}

/** Rename a node's label. Added nodes update in place; base nodes use `renamed`. */
export function overlayRenameNode(overlay, base, nodeId, label) {
  const o = normalizeOverlayShape(overlay)
  if (o.addedNodes.some(n => n.id === nodeId)) {
    return {
      ...o,
      addedNodes: o.addedNodes.map(n =>
        n.id === nodeId ? { ...n, label } : n
      ),
    }
  }
  return { ...o, renamed: { ...o.renamed, [nodeId]: label } }
}

/** Wire a new edge between two node handles (dedupes identical source/target). */
export function overlayAddEdge(overlay, source, target) {
  const o = normalizeOverlayShape(overlay)
  if (!source || !target || source === target) return o
  const id = `custom:${source}->${target}`
  if (o.addedEdges.some(e => e.id === id)) return o
  return { ...o, addedEdges: [...o.addedEdges, { id, source, target }] }
}

/** Remove an edge by id (overlay edge → drop it; base edge → record removal). */
export function overlayRemoveEdge(overlay, base, edgeId) {
  const o = normalizeOverlayShape(overlay)
  const wasAdded = o.addedEdges.some(e => e.id === edgeId)
  const addedEdges = o.addedEdges.filter(e => e.id !== edgeId)
  const removedEdgeIds =
    wasAdded || !baseEdgeIds(base).has(edgeId)
      ? o.removedEdgeIds.filter(id => id !== edgeId)
      : Array.from(new Set([...o.removedEdgeIds, edgeId]))
  return { ...o, addedEdges, removedEdgeIds }
}

/**
 * Persist per-node settings into the overlay node's `meta`.
 *
 * Added nodes update in place. For a BASE node (no addedNodes entry) we
 * materialize a thin overlay node that overrides only `meta` — the merge keeps
 * every other base field because addedNodes override base by id via spread, and
 * we copy the base node's identifying fields so the override is faithful.
 */
export function overlaySetNodeMeta(overlay, base, nodeId, meta) {
  const o = normalizeOverlayShape(overlay)
  const nextMeta = meta && typeof meta === 'object' ? meta : {}

  if (o.addedNodes.some(n => n.id === nodeId)) {
    return {
      ...o,
      addedNodes: o.addedNodes.map(n =>
        n.id === nodeId ? { ...n, meta: { ...(n.meta || {}), ...nextMeta } } : n
      ),
    }
  }

  // Base node → create/extend a metadata-only override node.
  const baseNode = (base?.nodes || []).find(n => n.id === nodeId)
  if (!baseNode) return o
  const override = {
    ...baseNode,
    meta: { ...(baseNode.meta || {}), ...nextMeta },
  }
  return { ...o, addedNodes: [...o.addedNodes, override] }
}

/** Read the effective settings (meta) of a node id from a MERGED topology. */
export function nodeMetaOf(merged, nodeId) {
  const n = (merged?.nodes || []).find(x => x.id === nodeId)
  return n && n.meta && typeof n.meta === 'object' ? n.meta : {}
}

/**
 * Splice a new node onto an existing edge: A→B becomes A→new and new→B.
 *
 * Records, in one immutable overlay update:
 *   - the new node (addedNodes),
 *   - removal of the spliced edge (base edge → removedEdgeIds; overlay edge → drop),
 *   - two new edges A→new and new→B (addedEdges).
 *
 * `edge` is the merged edge object being split ({ id, source, target }).
 */
export function overlayInsertNodeOnEdge(overlay, base, edge, node) {
  if (!edge || !edge.source || !edge.target || !node || !node.id) {
    return normalizeOverlayShape(overlay)
  }
  // 1) add the node, 2) remove the old edge, 3) wire the two halves.
  let o = overlayAddNode(overlay, node)
  o = overlayRemoveEdge(o, base, edge.id)
  o = overlayAddEdge(o, edge.source, node.id)
  o = overlayAddEdge(o, node.id, edge.target)
  return o
}
