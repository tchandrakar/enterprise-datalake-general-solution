// capabilityEdits.js — pure (component, …) → component transforms for the
// compose/wire UX (docs/04 §7.2). Editing the DAG means editing CAPABILITIES,
// never raw edges: dropping a Kafka edge onto a topic channel adds the topic to
// the source's emits (or the target's consumes); dropping a table edge adds the
// table to writes / reads. The deriver then recomputes edges, so the stored
// model can never encode an invalid wiring.
//
// Pure data — no design / redux imports. The Orchestration editor maps these
// over its working component set, then re-derives + re-validates.

import { capabilityOf, parseTableIdentity, tableIdentity } from './ports'

function withCapability(component, cap) {
  return { ...component, capability: cap }
}

const uniq = arr => Array.from(new Set(arr.filter(Boolean)))

const uniqTables = refs => {
  const seen = new Set()
  const out = []
  refs.forEach(r => {
    const id = tableIdentity(r)
    if (!id || seen.has(id)) return
    seen.add(id)
    out.push({ namespace: r.namespace ?? '', name: r.name ?? '' })
  })
  return out
}

/** Add a topic to a component's emitsTopics (makes it a producer of that topic). */
export function addEmitTopic(component, topic) {
  const cap = capabilityOf(component)
  return withCapability(component, {
    ...cap,
    emitsTopics: uniq([...cap.emitsTopics, topic]),
  })
}

/** Add a literal topic to a component's consumesTopics. */
export function addConsumeTopic(component, topic) {
  const cap = capabilityOf(component)
  return withCapability(component, {
    ...cap,
    consumesTopics: {
      ...cap.consumesTopics,
      literal: uniq([...cap.consumesTopics.literal, topic]),
    },
  })
}

/** Add a table (ns.name or {namespace,name}) to writesTables. */
export function addWriteTable(component, table) {
  const ref = typeof table === 'string' ? parseTableIdentity(table) : table
  const cap = capabilityOf(component)
  return withCapability(component, {
    ...cap,
    writesTables: uniqTables([...cap.writesTables, ref]),
  })
}

/** Add a table to readsTables. */
export function addReadTable(component, table) {
  const ref = typeof table === 'string' ? parseTableIdentity(table) : table
  const cap = capabilityOf(component)
  return withCapability(component, {
    ...cap,
    readsTables: uniqTables([...cap.readsTables, ref]),
  })
}

/** Remove a topic / table identity from any of the four quad fields. */
export function removeCapabilityIdentity(component, field, identity) {
  const cap = capabilityOf(component)
  switch (field) {
    case 'emitsTopics':
      return withCapability(component, {
        ...cap,
        emitsTopics: cap.emitsTopics.filter(t => t !== identity),
      })
    case 'consumesLiteral':
      return withCapability(component, {
        ...cap,
        consumesTopics: {
          ...cap.consumesTopics,
          literal: cap.consumesTopics.literal.filter(t => t !== identity),
        },
      })
    case 'readsTables':
      return withCapability(component, {
        ...cap,
        readsTables: cap.readsTables.filter(t => tableIdentity(t) !== identity),
      })
    case 'writesTables':
      return withCapability(component, {
        ...cap,
        writesTables: cap.writesTables.filter(t => tableIdentity(t) !== identity),
      })
    default:
      return component
  }
}

/**
 * Apply a wire (from OrchestrationCanvas.onWire) as a capability edit.
 *
 * The canvas resolves a compatible (sourcePort, targetPort). Because the bus is
 * bipartite, a wire is really "source emits/writes X" AND "target consumes/reads
 * X". We add whichever side the operator's drag implies is missing — but since
 * compatibility already required matching identities, we ensure BOTH sides
 * declare it (idempotent via uniq), guaranteeing the derived edge appears.
 *
 * Returns a new components array.
 */
export function applyWire(components, wire) {
  if (!wire?.sourcePort || !wire?.targetPort) return components
  const { source, target, sourcePort } = wire
  const identity = sourcePort.identity
  const isKafka = sourcePort.dataKind === 'KAFKA'

  return components.map(c => {
    if (c.id === source) {
      return isKafka ? addEmitTopic(c, identity) : addWriteTable(c, identity)
    }
    if (c.id === target) {
      return isKafka ? addConsumeTopic(c, identity) : addReadTable(c, identity)
    }
    return c
  })
}

/**
 * Add a capability identity to a single component by drilling a channel onto it
 * (the "drop onto a channel edits a component's capability" path, used by the
 * settings/capabilities panels). `role` ∈ emits|consumes|reads|writes.
 */
export function addCapabilityForChannel(component, channel, role) {
  if (channel.channelType === 'KAFKA_TOPIC') {
    if (role === 'emits') return addEmitTopic(component, channel.topicName)
    if (role === 'consumes') return addConsumeTopic(component, channel.topicName)
  } else {
    const id = tableIdentity({ namespace: channel.namespace, name: channel.tableName })
    if (role === 'writes') return addWriteTable(component, id)
    if (role === 'reads') return addReadTable(component, id)
  }
  return component
}
