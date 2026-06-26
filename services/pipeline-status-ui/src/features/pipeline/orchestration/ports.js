// ports.js — the pure compile-to-ports projection of a component's capability
// quad (docs/04 §2.3). This is the SAME function the backend's GraphDeriver runs;
// keeping a faithful mirror here is what lets the canvas render exactly the
// handles the server will accept an edge for — no more, no less.
//
// Pure data — NO design imports (no @mui/*, no @xyflow/*). The canvas + the
// client validateGraph both import this so the rendered handles and the
// validator can never disagree.

/** Port data kinds — one per transport the model understands today. */
export const DATA_KIND = {
  KAFKA: 'KAFKA',
  TABLE: 'TABLE',
}

/** Port directions. OUT renders on the right, IN on the left (LR layout). */
export const PORT_DIR = {
  IN: 'IN',
  OUT: 'OUT',
}

/** Canonical "ns.name" identity string for an Iceberg table ref. */
export function tableIdentity(ref) {
  if (!ref) return ''
  if (typeof ref === 'string') return ref
  const ns = ref.namespace ?? ref.ns ?? ''
  const name = ref.name ?? ref.table ?? ''
  return ns ? `${ns}.${name}` : name
}

/** Parse "ns.name" back into a TableRef (first dot splits ns from name). */
export function parseTableIdentity(identity) {
  const s = String(identity || '')
  const dot = s.indexOf('.')
  if (dot < 0) return { namespace: '', name: s }
  return { namespace: s.slice(0, dot), name: s.slice(dot + 1) }
}

/**
 * Normalize a component's (possibly partial) capability quad to a stable shape
 * with all four arrays + a consume spec present. Accepts either the authoritative
 * `capability` sub-object or a flat component carrying the four fields directly.
 */
export function normalizeCapability(cap) {
  const c = cap || {}
  const consume = c.consumesTopics || {}
  return {
    emitsTopics: Array.isArray(c.emitsTopics) ? c.emitsTopics.filter(Boolean) : [],
    consumesTopics: {
      literal: Array.isArray(consume.literal)
        ? consume.literal.filter(Boolean)
        : [],
      pattern:
        typeof consume.pattern === 'string' && consume.pattern
          ? consume.pattern
          : null,
    },
    readsTables: (Array.isArray(c.readsTables) ? c.readsTables : []).map(t => ({
      namespace: t.namespace ?? '',
      name: t.name ?? '',
    })),
    writesTables: (Array.isArray(c.writesTables) ? c.writesTables : []).map(
      t => ({ namespace: t.namespace ?? '', name: t.name ?? '' })
    ),
  }
}

/** Read a component's capability whether it lives in `.capability` or inline. */
export function capabilityOf(component) {
  if (!component) return normalizeCapability(null)
  return normalizeCapability(component.capability || component)
}

/**
 * Compile a component descriptor to its typed ports (docs/04 §2.3 table):
 *   each emitsTopics[t]              -> OUT / KAFKA / t
 *   each writesTables[ns.n]          -> OUT / TABLE / ns.n
 *   each consumesTopics.literal[t]   -> IN  / KAFKA / t
 *   consumesTopics.pattern (if set)  -> IN  / KAFKA / <pattern> (matchKind:pattern)
 *   each readsTables[ns.n]           -> IN  / TABLE / ns.n
 *
 * Port `id` is stable + unique within a node so React Flow handle ids stay
 * deterministic across renders. The KEY CONSEQUENCE the spec calls out: a
 * component with empty emitsTopics yields ZERO kafka-out ports, so no kafka-out
 * handle can be drawn (the structural invariant is visible).
 */
export function compileToPorts(component) {
  const cap = capabilityOf(component)
  const ownerId = component?.id
  const ports = []

  cap.emitsTopics.forEach(topic => {
    ports.push({
      id: `out:kafka:${topic}`,
      ownerId,
      direction: PORT_DIR.OUT,
      dataKind: DATA_KIND.KAFKA,
      identity: topic,
      matchKind: 'literal',
    })
  })
  cap.writesTables.forEach(t => {
    const identity = tableIdentity(t)
    ports.push({
      id: `out:table:${identity}`,
      ownerId,
      direction: PORT_DIR.OUT,
      dataKind: DATA_KIND.TABLE,
      identity,
      matchKind: 'literal',
    })
  })
  cap.consumesTopics.literal.forEach(topic => {
    ports.push({
      id: `in:kafka:${topic}`,
      ownerId,
      direction: PORT_DIR.IN,
      dataKind: DATA_KIND.KAFKA,
      identity: topic,
      matchKind: 'literal',
    })
  })
  if (cap.consumesTopics.pattern) {
    ports.push({
      id: `in:kafka-pattern:${cap.consumesTopics.pattern}`,
      ownerId,
      direction: PORT_DIR.IN,
      dataKind: DATA_KIND.KAFKA,
      identity: cap.consumesTopics.pattern,
      matchKind: 'pattern',
    })
  }
  cap.readsTables.forEach(t => {
    const identity = tableIdentity(t)
    ports.push({
      id: `in:table:${identity}`,
      ownerId,
      direction: PORT_DIR.IN,
      dataKind: DATA_KIND.TABLE,
      identity,
      matchKind: 'literal',
    })
  })

  return ports
}

/** Convert a Kafka subscribe pattern (e.g. "ingest.events.*") to a RegExp. */
export function patternToRegex(pattern) {
  const escaped = String(pattern || '')
    .replace(/[.+?^${}()|[\]\\]/g, '\\$&')
    .replace(/\*/g, '.*')
  return new RegExp(`^${escaped}$`)
}

/** True when a topic name is matched by a literal-or-pattern consume IN port. */
export function consumeMatches(inPort, topicName) {
  if (!inPort || inPort.dataKind !== DATA_KIND.KAFKA) return false
  if (inPort.matchKind === 'pattern') {
    return patternToRegex(inPort.identity).test(topicName)
  }
  return inPort.identity === topicName
}

/**
 * Compatibility test used by both the deriver and the canvas drag-highlight:
 * an OUT port may connect to an IN port iff same dataKind AND identity matches
 * (TABLE: exact ns.name; KAFKA: literal equality OR the IN port's pattern
 * matches the OUT topic). Channels bridge the two legs but the typing is the
 * same on each leg, so this single predicate covers both halves.
 */
export function portsCompatible(outPort, inPort) {
  if (!outPort || !inPort) return false
  if (outPort.direction !== PORT_DIR.OUT || inPort.direction !== PORT_DIR.IN) {
    return false
  }
  if (outPort.dataKind !== inPort.dataKind) return false // R5 data-kind
  if (outPort.dataKind === DATA_KIND.KAFKA) {
    return consumeMatches(inPort, outPort.identity)
  }
  return outPort.identity === inPort.identity // TABLE: exact identity
}
