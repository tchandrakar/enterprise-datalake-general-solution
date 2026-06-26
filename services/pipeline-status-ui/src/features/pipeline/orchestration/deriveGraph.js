// deriveGraph.js — the CLIENT MIRROR of the backend GraphDeriver (docs/04 §4.1).
//
// The authoritative derived graph comes from GET /api/v1/orchestration/graph;
// this local deriver re-runs the SAME pure function while the operator is
// composing (editing capabilities) so the canvas can show edges update live
// BEFORE a Save round-trips to the server. The bus is bipartite: components +
// channels are the two vertex families and every edge is component↔channel.
//
// Output envelope matches normalizeTopology's shape ({ nodes, edges, layers })
// so ReactFlowDag can render it with zero changes — plus a per-node `ports` array
// (for typed handles) and a top-level `violations` array.
//
// Pure data — no design / redux imports.

import {
  DATA_KIND,
  PORT_DIR,
  capabilityOf,
  compileToPorts,
  consumeMatches,
  tableIdentity,
} from './ports'
import { validateGraph } from './validateGraph'

/** Stable channel node id (matches the seed convention in docs/04 §3). */
export function channelNodeId(channel) {
  if (channel.id) return channel.id
  if (channel.channelType === 'KAFKA_TOPIC') return `kafka.${channel.topicName}`
  return `tbl.${tableIdentity({ namespace: channel.namespace, name: channel.tableName })}`
}

/** Build a channel → graph-node descriptor (kind topic|table for the renderer). */
function channelToNode(channel) {
  const isKafka = channel.channelType === 'KAFKA_TOPIC'
  const id = channelNodeId(channel)
  return {
    id,
    label: isKafka
      ? channel.topicName
      : tableIdentity({ namespace: channel.namespace, name: channel.tableName }),
    kind: isKafka ? 'topic' : 'table',
    type: isKafka ? 'kafka_topic' : 'table',
    layer: isKafka ? 'kafka' : channel.namespace,
    channel: true,
    topic: isKafka ? channel.topicName : undefined,
    namespace: isKafka ? undefined : channel.namespace,
    table: isKafka ? undefined : channel.tableName,
    dataKind: isKafka ? DATA_KIND.KAFKA : DATA_KIND.TABLE,
    meta: channel.meta || {},
  }
}

/** Build a component → graph-node descriptor, carrying its compiled ports. */
function componentToNode(component) {
  return {
    id: component.id,
    label: component.label || component.id,
    kind: component.kind,
    type: component.typeId || component.kind,
    typeId: component.typeId,
    layer: component.layer,
    icon: component.icon,
    jobId: component.jobId,
    containerName: component.containerName,
    sparkUiUrl: component.sparkUiUrl,
    capability: capabilityOf(component),
    ports: compileToPorts(component),
    override: !!component.override,
    meta: component.meta || {},
  }
}

/**
 * derive(components, channels) — the pure derivation.
 *
 * For each OUT port of each component, find the channel it targets, then every
 * IN port (of any component) the channel can feed, and yield the two legs
 * component→channel and channel→component. Edges are NEVER persisted; they are a
 * function of declared capabilities, so the graph cannot encode an invalid wire.
 *
 * @returns { nodes, edges, layers, violations, order }
 */
export function deriveGraph(components = [], channels = [], opts = {}) {
  const compNodes = components.map(componentToNode)
  const chanNodes = channels.map(channelToNode)

  // Index channels by identity so OUT ports resolve their bridging channel.
  const kafkaChannelByTopic = new Map()
  const tableChannelByIdentity = new Map()
  channels.forEach(ch => {
    const node = channelToNode(ch)
    if (ch.channelType === 'KAFKA_TOPIC') {
      kafkaChannelByTopic.set(ch.topicName, node)
    } else {
      tableChannelByIdentity.set(
        tableIdentity({ namespace: ch.namespace, name: ch.tableName }),
        node
      )
    }
  })

  // Pre-compile every component's IN ports for the feed-leg match.
  const inPortsByComponent = compNodes.map(n => ({
    ownerId: n.id,
    inPorts: (n.ports || []).filter(p => p.direction === PORT_DIR.IN),
  }))

  const edges = []
  const seen = new Set()
  const pushEdge = (source, target, channelId, dataKind, identity) => {
    const id = `${source}->${channelId}->${target}`
    if (seen.has(id)) return
    seen.add(id)
    edges.push({
      id: `${source}->${channelId}`,
      source,
      target: channelId,
      dataKind,
      identity,
      // leg 1 source→channel; leg 2 channel→target is added separately
    })
    edges.push({
      id: `${channelId}->${target}`,
      source: channelId,
      target,
      dataKind,
      identity,
    })
  }

  compNodes.forEach(srcNode => {
    ;(srcNode.ports || [])
      .filter(p => p.direction === PORT_DIR.OUT)
      .forEach(out => {
        if (out.dataKind === DATA_KIND.KAFKA) {
          const chan = kafkaChannelByTopic.get(out.identity)
          if (!chan) return
          inPortsByComponent.forEach(({ ownerId, inPorts }) => {
            if (ownerId === srcNode.id) return
            const matched = inPorts.some(
              ip =>
                ip.dataKind === DATA_KIND.KAFKA &&
                consumeMatches(ip, out.identity)
            )
            if (matched) {
              pushEdge(srcNode.id, ownerId, chan.id, DATA_KIND.KAFKA, out.identity)
            }
          })
        } else {
          const chan = tableChannelByIdentity.get(out.identity)
          if (!chan) return
          inPortsByComponent.forEach(({ ownerId, inPorts }) => {
            if (ownerId === srcNode.id) return
            const matched = inPorts.some(
              ip =>
                ip.dataKind === DATA_KIND.TABLE && ip.identity === out.identity
            )
            if (matched) {
              pushEdge(srcNode.id, ownerId, chan.id, DATA_KIND.TABLE, out.identity)
            }
          })
        }
      })
  })

  // Dedupe edge ids (leg ids can repeat when several consumers share a channel).
  const edgeById = new Map()
  edges.forEach(e => edgeById.set(e.id, e))

  const { violations, order } = validateGraph({
    components,
    channels,
    componentTypes: opts.componentTypes,
    jobsRegistry: opts.jobsRegistry,
    options: opts.validateOptions,
  })

  // Tag edges that violate a typing rule (override edges) so the canvas can
  // render them red-dashed with a rule tooltip (R15).
  const overrideOwners = new Set(
    violations.filter(x => x.rule === 'R15').map(x => x.nodeId)
  )
  const finalEdges = Array.from(edgeById.values()).map(e => {
    const owner = compNodes.find(n => n.id === e.source || n.id === e.target)
    const isOverride = owner && overrideOwners.has(owner.id)
    return isOverride
      ? { ...e, typingViolation: true, violatedRule: 'R15' }
      : e
  })

  return {
    name: 'derived',
    version: undefined,
    layers: [],
    nodes: [...compNodes, ...chanNodes],
    edges: finalEdges,
    violations,
    order,
  }
}
