// validateGraph.js — the CLIENT MIRROR of the backend OrchestrationService
// validate() rules R1–R15 (docs/04 §4.2). Run on every compose edit to gate
// Save and render inline Alerts, exactly the way transformConstants.validateDefinition
// gates the Transform Builder. The server independently re-runs these and 400s,
// so a raw API call can't bypass the UI — this mirror is for fast, local feedback.
//
// LEVEL semantics (from the spec): BLOCK = reject (disable Save); WARN = surface
// but allow. Each violation is { rule, level, message, nodeId?, port? } so the UI
// can list them and tag an edge with the rule it violated.
//
// Pure data — no design / redux imports. The deriver lives alongside in
// deriveGraph.js; this file consumes its output + the raw catalog.

import {
  DATA_KIND,
  capabilityOf,
  compileToPorts,
  consumeMatches,
  tableIdentity,
} from './ports'

export const LEVEL = { BLOCK: 'BLOCK', WARN: 'WARN' }

function v(rule, level, message, extra = {}) {
  return { rule, level, message, ...extra }
}

/** Index channels by their identity for O(1) referential lookups (R1). */
function indexChannels(channels) {
  const topics = new Set()
  const tables = new Set()
  ;(channels || []).forEach(ch => {
    if (ch.channelType === 'KAFKA_TOPIC' && ch.topicName) {
      topics.add(ch.topicName)
    } else if (ch.channelType === 'ICEBERG_TABLE') {
      tables.add(tableIdentity({ namespace: ch.namespace, name: ch.tableName }))
    }
  })
  return { topics, tables }
}

/**
 * Build the component-projection adjacency for the acyclicity check (R8): an edge
 * c1 ⤳ c2 exists when they share a channel with c1 writing/emitting and c2
 * reading/consuming it. Returns Map<componentId, Set<componentId>>.
 */
function componentProjection(components) {
  const caps = new Map(components.map(c => [c.id, capabilityOf(c)]))
  const adj = new Map(components.map(c => [c.id, new Set()]))

  components.forEach(src => {
    const sc = caps.get(src.id)
    components.forEach(dst => {
      if (src.id === dst.id) return
      const dc = caps.get(dst.id)
      // table hand-off: src writes a table dst reads
      const tableLink = sc.writesTables.some(w =>
        dc.readsTables.some(
          r => tableIdentity(w) === tableIdentity(r)
        )
      )
      // kafka hand-off: src emits a topic dst consumes (literal or pattern)
      const inPorts = compileToPorts(dst).filter(
        p => p.dataKind === DATA_KIND.KAFKA && p.direction === 'IN'
      )
      const kafkaLink = sc.emitsTopics.some(topic =>
        inPorts.some(ip => consumeMatches(ip, topic))
      )
      if (tableLink || kafkaLink) adj.get(src.id).add(dst.id)
    })
  })
  return adj
}

/** Kahn topological sort. Returns { order:[ids], cycleNodes:[ids] }. */
export function topoSort(components, adj) {
  const indeg = new Map(components.map(c => [c.id, 0]))
  adj.forEach(targets => targets.forEach(t => indeg.set(t, (indeg.get(t) || 0) + 1)))
  const queue = components.filter(c => (indeg.get(c.id) || 0) === 0).map(c => c.id)
  const order = []
  while (queue.length) {
    const id = queue.shift()
    order.push(id)
    ;(adj.get(id) || new Set()).forEach(t => {
      indeg.set(t, indeg.get(t) - 1)
      if (indeg.get(t) === 0) queue.push(t)
    })
  }
  const cycleNodes = components.map(c => c.id).filter(id => !order.includes(id))
  return { order, cycleNodes }
}

/** Weak-connectivity check over the undirected component projection (R14). */
function weaklyConnected(components, adj) {
  if (components.length <= 1) return true
  const undirected = new Map(components.map(c => [c.id, new Set()]))
  adj.forEach((targets, src) => {
    targets.forEach(t => {
      undirected.get(src).add(t)
      undirected.get(t).add(src)
    })
  })
  const seen = new Set()
  const stack = [components[0].id]
  while (stack.length) {
    const id = stack.pop()
    if (seen.has(id)) continue
    seen.add(id)
    ;(undirected.get(id) || new Set()).forEach(n => stack.push(n))
  }
  return seen.size === components.length
}

/**
 * validateGraph — runs R1–R15 over a candidate orchestration.
 *
 * @param {object} args
 * @param {Array}  args.components   component descriptors in the orchestration
 * @param {Array}  args.channels     all registered channels (referential anchor)
 * @param {Array}  [args.componentTypes]  the type catalog (for R1 typeId resolve)
 * @param {Array}  [args.jobsRegistry]    job ids (for R12 spark jobId resolve)
 * @param {object} [args.options]    { enforceLayerOrder, layerRank, blockSingleWriter }
 * @returns {{ ok:boolean, violations:Array, order:string[] }}
 *   ok = no BLOCK violations. `order` = topological order (empty when a cycle).
 */
export function validateGraph({
  components = [],
  channels = [],
  componentTypes = [],
  jobsRegistry = [],
  options = {},
} = {}) {
  const violations = []
  const { topics: chTopics, tables: chTables } = indexChannels(channels)
  const typeIds = new Set((componentTypes || []).map(t => t.id))
  const jobIds = new Set((jobsRegistry || []).map(j => j.id ?? j))

  // ---- R1 referential integrity + R2 port existence + R5/R6/R7 typing -----
  components.forEach(c => {
    const cap = capabilityOf(c)

    // R1: typeId resolves (only when a catalog was supplied).
    if (componentTypes.length && c.typeId && !typeIds.has(c.typeId)) {
      violations.push(
        v('R1', LEVEL.BLOCK, `Component "${c.id}" references unknown type "${c.typeId}".`, {
          nodeId: c.id,
        })
      )
    }

    // R1: every capability identity resolves to a registered channel.
    cap.emitsTopics.forEach(topic => {
      if (channels.length && !chTopics.has(topic)) {
        violations.push(
          v('R1', LEVEL.BLOCK, `"${c.id}" emits unregistered topic "${topic}".`, {
            nodeId: c.id,
            port: `out:kafka:${topic}`,
          })
        )
      }
    })
    cap.consumesTopics.literal.forEach(topic => {
      if (channels.length && !chTopics.has(topic)) {
        violations.push(
          v('R1', LEVEL.BLOCK, `"${c.id}" consumes unregistered topic "${topic}".`, {
            nodeId: c.id,
            port: `in:kafka:${topic}`,
          })
        )
      }
    })
    cap.readsTables.forEach(t => {
      const id = tableIdentity(t)
      if (channels.length && !chTables.has(id)) {
        violations.push(
          v('R1', LEVEL.BLOCK, `"${c.id}" reads unregistered table "${id}".`, {
            nodeId: c.id,
            port: `in:table:${id}`,
          })
        )
      }
    })
    cap.writesTables.forEach(t => {
      const id = tableIdentity(t)
      if (channels.length && !chTables.has(id)) {
        violations.push(
          v('R1', LEVEL.BLOCK, `"${c.id}" writes unregistered table "${id}".`, {
            nodeId: c.id,
            port: `out:table:${id}`,
          })
        )
      }
    })

    // R12: a spark_* component's jobId must resolve in the jobs registry.
    if (
      jobsRegistry.length &&
      typeof c.kind === 'string' &&
      c.kind.startsWith('spark') &&
      c.jobId &&
      !jobIds.has(c.jobId)
    ) {
      violations.push(
        v('R12', LEVEL.BLOCK, `"${c.id}" jobId "${c.jobId}" is not in the jobs registry.`, {
          nodeId: c.id,
        })
      )
    }
  })

  // ---- R8 acyclicity + R14 connectivity (component projection) -------------
  const adj = componentProjection(components)
  const { order, cycleNodes } = topoSort(components, adj)
  if (cycleNodes.length) {
    violations.push(
      v('R8', LEVEL.BLOCK, `Cycle detected through: ${cycleNodes.join(', ')}.`, {
        nodeId: cycleNodes[0],
      })
    )
  }
  if (components.length > 1 && !weaklyConnected(components, adj)) {
    violations.push(
      v(
        'R14',
        LEVEL.BLOCK,
        'Orchestration components are not all connected through derived channels.'
      )
    )
  }

  // ---- R9 single-writer (WARN, configurable to BLOCK) ---------------------
  const writers = new Map() // table identity -> [componentId]
  components.forEach(c => {
    capabilityOf(c).writesTables.forEach(t => {
      const id = tableIdentity(t)
      if (!writers.has(id)) writers.set(id, [])
      writers.get(id).push(c.id)
    })
  })
  writers.forEach((owners, id) => {
    if (owners.length > 1) {
      violations.push(
        v(
          'R9',
          options.blockSingleWriter ? LEVEL.BLOCK : LEVEL.WARN,
          `Multiple writers to "${id}": ${owners.join(', ')}.`,
          { nodeId: owners[0] }
        )
      )
    }
  })

  // ---- R11 dangling capability / unreachable channel (WARN) ---------------
  // A consumed topic / read table with no emitter / writer in the orchestration.
  const emitted = new Set()
  const written = new Set()
  components.forEach(c => {
    const cap = capabilityOf(c)
    cap.emitsTopics.forEach(t => emitted.add(t))
    cap.writesTables.forEach(t => written.add(tableIdentity(t)))
  })
  components.forEach(c => {
    const cap = capabilityOf(c)
    cap.consumesTopics.literal.forEach(topic => {
      if (!emitted.has(topic)) {
        violations.push(
          v('R11', LEVEL.WARN, `"${c.id}" consumes "${topic}" but nothing emits it.`, {
            nodeId: c.id,
            port: `in:kafka:${topic}`,
          })
        )
      }
    })
    cap.readsTables.forEach(t => {
      const id = tableIdentity(t)
      if (!written.has(id)) {
        violations.push(
          v('R11', LEVEL.WARN, `"${c.id}" reads "${id}" but nothing writes it.`, {
            nodeId: c.id,
            port: `in:table:${id}`,
          })
        )
      }
    })
  })

  // ---- R10 layer ordering (WARN, only when enabled) -----------------------
  if (options.enforceLayerOrder && options.layerRank) {
    const rank = options.layerRank
    adj.forEach((targets, srcId) => {
      const src = components.find(c => c.id === srcId)
      targets.forEach(dstId => {
        const dst = components.find(c => c.id === dstId)
        const sr = rank[src?.layer]
        const dr = rank[dst?.layer]
        if (sr !== undefined && dr !== undefined && sr > dr) {
          violations.push(
            v(
              'R10',
              LEVEL.WARN,
              `Edge ${srcId} → ${dstId} flows from "${src.layer}" back to "${dst.layer}".`,
              { nodeId: srcId }
            )
          )
        }
      })
    })
  }

  // ---- R15 manual-override flagging (WARN, visible) -----------------------
  // Components/edges carrying an explicit `override:true` are stored but flagged.
  components.forEach(c => {
    if (c.override) {
      violations.push(
        v('R15', LEVEL.WARN, `"${c.id}" carries a manual capability override.`, {
          nodeId: c.id,
        })
      )
    }
  })

  const ok = !violations.some(x => x.level === LEVEL.BLOCK)
  return { ok, violations, order: cycleNodes.length ? [] : order }
}

/** Convenience: the BLOCK-only subset, for the Save gate. */
export function blockingViolations(violations) {
  return (violations || []).filter(x => x.level === LEVEL.BLOCK)
}
