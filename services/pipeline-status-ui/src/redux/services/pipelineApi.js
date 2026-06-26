import { createApi } from '@reduxjs/toolkit/query/react'

import { axiosBaseQuery } from '../../lib/api/baseQuery'

const FAST_POLL = Number(import.meta.env.VITE_POLL_INTERVAL_MS || 2000)
const TOPOLOGY_POLL = Number(import.meta.env.VITE_TOPOLOGY_POLL_MS || 60000)
const LOGS_POLL = Number(import.meta.env.VITE_LOGS_POLL_MS || 3000)

// ---------------------------------------------------------------------------
// DTO normalizers
//
// The control-plane-api returns reactive DTOs whose field names differ from the
// stable internal shape the UI components consume. We normalize once here (in
// transformResponse) so pages/components depend on ONE shape and the backend
// contract can evolve without touching the views. This module is design-
// agnostic (pure data); it never imports a UI library.
//
// Endpoints (real, all under /api/v1):
//   pipeline/topology, pipeline/status, pipeline/nodes/{id}/batches|errors,
//   tables, tables/{ns}/{t}[/sample|/snapshots], query (POST), jobs,
//   jobs/{id}/{start|stop|restart|pause}, kafka/topics[/{t}/peek],
//   ingest/replay (POST), events, metrics/series.
// ---------------------------------------------------------------------------

const num = v => (v === null || v === undefined ? undefined : Number(v))

/** Topology envelope -> { nodes:[{id,label,kind,layer,namespace,table,...}], edges:[...] }. */
function normalizeTopology(t) {
  const nodes = (t?.nodes || []).map(n => ({
    id: n.id,
    label: n.label || n.id,
    kind: n.kind,
    type: n.type, // fine-grained node type → nodeTypeConfig (settings + drilldown)
    layer: n.layer,
    icon: n.icon,
    jobId: n.jobId,
    containerName: n.containerName, // spark nodes: docker container for live logs
    sparkUiUrl: n.sparkUiUrl, // spark nodes: Spark UI link
    topic: n.topic, // kafka nodes: topic for lag/peek
    datasets: n.datasets || [],
    namespace: n.table?.namespace,
    table: n.table?.name,
    meta: n.meta || {},
  }))
  const edges = (t?.edges || []).map(e => ({
    id: e.id || `${e.source}->${e.target}`,
    source: e.source,
    target: e.target,
    label: e.label,
  }))
  return {
    version: t?.version,
    name: t?.name,
    layers: t?.layers || [],
    nodes,
    edges,
  }
}

/**
 * TopologyOverlay envelope -> stable overlay shape consumed by the editor + merge.
 * The backend returns null collections as omitted fields; normalize to arrays/obj
 * so the UI never null-checks. `updatedAt` is epoch-millis (or undefined).
 */
function normalizeOverlay(o) {
  return {
    addedNodes: (o?.addedNodes || []).map(n => ({
      id: n.id,
      label: n.label || n.id,
      kind: n.kind,
      type: n.type, // preserve fine-grained type through the overlay roundtrip
      layer: n.layer,
      icon: n.icon,
      meta: n.meta || {}, // per-node settings (trigger interval, checkpoint, …)
    })),
    removedNodeIds: o?.removedNodeIds || [],
    renamed: o?.renamed || {},
    addedEdges: (o?.addedEdges || []).map(e => ({
      id: e.id || `${e.source}->${e.target}`,
      source: e.source,
      target: e.target,
      label: e.label,
    })),
    removedEdgeIds: o?.removedEdgeIds || [],
    updatedAt: o?.updatedAt ?? undefined,
  }
}

/** NodeStatus[] (Flux) -> { nodes:[{id,status,rowsPerSec,lagSeconds,...}] }. */
function normalizeStatus(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    nodes: arr.map(s => ({
      id: s.nodeId,
      status: s.state, // OK | DEGRADED | DOWN | UNKNOWN -> StatusPill normalizes
      rowsPerSec: num(s.rowsPerSec),
      lagSeconds: num(s.lagSeconds),
      rowCount: num(s.rowCount),
      snapshotId: s.lastSnapshotId ?? undefined,
      lastUpdated: s.lastUpdated,
      batchCount: num(s.batchCount),
      errorCount: num(s.errorCount),
    })),
  }
}

/** TableSummary -> flat internal table row. */
function normalizeTable(t) {
  if (!t) return null
  return {
    namespace: t.namespace,
    name: t.name,
    location: t.location,
    format: t.format, // CoW | MoR
    rowCount: num(t.rowCount),
    fileCount: num(t.fileCount),
    sizeBytes: num(t.totalSizeBytes),
    snapshotId: t.currentSnapshotId ?? undefined,
    lastUpdated: t.lastUpdated,
    partitionFields: t.partitionFields || [],
    columns: (t.columns || []).map(c => ({
      id: c.id,
      name: c.name,
      type: c.type,
      nullable: !c.required,
      doc: c.doc,
    })),
  }
}

/** QueryResponse (columns + array-of-arrays rows) -> { columns:[name], rows:[obj], ... }. */
function normalizeQuery(q) {
  const colMeta = q?.columns || []
  const columns = colMeta.map(c => c.name)
  const rows = (q?.rows || []).map((row, idx) => {
    const obj = { __id: idx }
    columns.forEach((name, i) => {
      const v = Array.isArray(row) ? row[i] : row?.[name]
      obj[name] = v === null || v === undefined ? '' : v
    })
    return obj
  })
  return {
    columns,
    columnTypes: colMeta.reduce((acc, c) => ({ ...acc, [c.name]: c.type }), {}),
    rows,
    durationMs: num(q?.durationMs),
    rowCount: num(q?.rowCount),
    truncated: !!q?.truncated,
    state: q?.state,
    errorMessage: q?.errorMessage,
  }
}

/**
 * Turn the raw information_schema.columns result (rows of
 * [table_schema, table_name, column_name, data_type]) into a CodeMirror
 * `SQLNamespace` for schema-aware autocomplete. Shape:
 *   { lakehouse: { bronze: { nppes_npi_monthly: [ {label,type,detail}, … ] } } }
 * so typing `lakehouse.bronze.<tab>` completes tables and
 * `lakehouse.bronze.nppes_npi_monthly.<tab>` (or unqualified after FROM)
 * completes columns. Degrades to {} when Trino/information_schema is unavailable.
 */
function buildQuerySchema(q) {
  const rows = q?.rows || []
  const cat = {}
  const tables = []
  for (const r of rows) {
    if (!Array.isArray(r)) continue
    const [schema, table, col, dtype] = r
    if (!schema || !table) continue
    cat[schema] = cat[schema] || {}
    if (!cat[schema][table]) {
      cat[schema][table] = []
      tables.push(`lakehouse.${schema}.${table}`)
    }
    if (col) {
      cat[schema][table].push({
        label: String(col),
        type: 'property',
        detail: dtype ? String(dtype) : 'column',
      })
    }
  }
  return {
    namespace: { lakehouse: cat },
    tables,
    schemas: Object.keys(cat),
    tableCount: tables.length,
    columnCount: rows.length,
  }
}

/** SnapshotEntry[] -> stable snapshot rows. */
function normalizeSnapshots(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    snapshots: arr.map(s => ({
      snapshotId: s.snapshotId,
      parentId: s.parentSnapshotId,
      committedAt: s.committedAt,
      operation: s.operation,
      addedRecords: num(s.addedRecords),
      deletedRecords: num(s.deletedRecords),
      totalRecords: num(s.totalRecords),
      addedDataFiles: num(s.addedFiles),
      totalFiles: num(s.totalFiles),
      totalSizeBytes: undefined, // not provided per-snapshot by the API
    })),
  }
}

/** BatchSummary[] -> drilldown batch rows. */
function normalizeBatches(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    batches: arr.map(b => ({
      batchId: b.batchId,
      rowsIn: num(b.inputRows),
      rowsOut: num(b.outputRows),
      durationMs: num(b.durationMs),
      state: b.state,
      finishedAt: b.finishedAt,
      startedAt: b.startedAt,
      errorMessage: b.errorMessage,
    })),
  }
}

/** ErrorEntry[] -> drilldown error rows. */
function normalizeErrors(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    errors: arr.map((e, idx) => ({
      id: `${e.nodeId || 'n'}-${e.ts || idx}`,
      when: e.ts,
      level: e.level,
      message: e.message,
      stackTrace: e.stackTrace,
    })),
  }
}

/** JobInfo[] -> jobs grid rows. */
function normalizeJobs(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    jobs: arr.map(j => ({
      id: j.id,
      name: j.name || j.id,
      kind: j.kind,
      status: j.state, // RUNNING | PAUSED | FAILED | ...
      driver: j.driverHost || j.applicationId || '—',
      lastError: j.lastError,
      submittedAt: j.submittedAt,
      startedAt: j.startedAt,
      lastBatchAt: j.startedAt,
    })),
  }
}

/** KafkaTopicInfo[] -> topic grid rows. */
function normalizeTopics(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    topics: arr.map(t => ({
      name: t.name,
      partitions: num(t.partitions),
      replicationFactor: num(t.replicationFactor),
      messageCount: num(t.totalMessages),
      earliestOffset: num(t.earliestOffset),
      latestOffset: num(t.latestOffset),
    })),
  }
}

/** KafkaLag -> { topic, totalLag, groups:[{groupId,state,totalLag,partitions:[...]}] }. */
function normalizeLag(l) {
  return {
    topic: l?.topic,
    totalLag: num(l?.totalLag),
    groups: (l?.consumerGroups || []).map(g => ({
      groupId: g.groupId,
      state: g.state,
      totalLag: num(g.totalLag),
      partitions: (g.partitions || []).map(p => ({
        partition: p.partition,
        committedOffset: num(p.committedOffset),
        endOffset: num(p.endOffset),
        lag: num(p.lag),
      })),
    })),
  }
}

/** KafkaMessage[] -> peek envelope. */
function normalizePeek(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    messages: arr.map(m => ({
      partition: m.partition,
      offset: m.offset,
      timestamp: m.timestamp,
      key: m.key,
      value: m.value,
      headers: m.headers,
    })),
  }
}

/** NodeLogs envelope -> { nodeId, source, lines:[...], note? }. Always non-throwing. */
function normalizeLogs(d) {
  return {
    nodeId: d?.nodeId,
    source: d?.source,
    lines: Array.isArray(d?.lines) ? d.lines : [],
    note: d?.note,
  }
}

/** MetricsSeries -> array of y-values for the sparkline. */
function normalizeSeries(s) {
  const points = (s?.points || [])
    .map(p => num(p.value))
    .filter(v => v !== undefined)
  return { nodeId: s?.nodeId, metric: s?.metric, values: points }
}

// ---------------------------------------------------------------------------
// Orchestration normalizers (docs/04 §6). These backend contracts are stable
// camelCase JSON, so the normalizers are mostly pass-through with defensive
// array/object defaults — the same approach used for /events + /transform-
// definitions. They never null-check downstream because we normalize once here.
// ---------------------------------------------------------------------------

/** ComponentType[] -> the pluggable palette catalog. */
function normalizeComponentTypes(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    componentTypes: arr.map(t => ({
      id: t.id,
      kind: t.kind,
      defaultLayer: t.defaultLayer,
      label: t.label || t.id,
      icon: t.icon,
      capabilitySlots: t.capabilitySlots || {
        canEmit: false,
        canConsume: false,
        canRead: false,
        canWrite: false,
      },
      settingsSchema: Array.isArray(t.settingsSchema) ? t.settingsSchema : [],
      drilldownTabs: Array.isArray(t.drilldownTabs) ? t.drilldownTabs : [],
      enabled: t.enabled !== false,
    })),
  }
}

/** Component (capability instance) -> stable shape; capability quad always present. */
function normalizeComponent(c) {
  if (!c) return null
  const cap = c.capability || {}
  const consume = cap.consumesTopics || {}
  return {
    id: c.id,
    typeId: c.typeId,
    kind: c.kind,
    layer: c.layer,
    label: c.label || c.id,
    icon: c.icon,
    capability: {
      emitsTopics: cap.emitsTopics || [],
      consumesTopics: {
        literal: consume.literal || [],
        pattern: consume.pattern || null,
      },
      readsTables: cap.readsTables || [],
      writesTables: cap.writesTables || [],
    },
    capabilityMode: c.capabilityMode || 'static',
    capabilitySource: c.capabilitySource,
    jobId: c.jobId,
    containerName: c.containerName,
    sparkUiUrl: c.sparkUiUrl,
    override: !!c.override,
    meta: c.meta || {},
    enabled: c.enabled !== false,
  }
}

/** Channel -> stable shape (KAFKA_TOPIC | ICEBERG_TABLE). */
function normalizeChannel(c) {
  if (!c) return null
  return {
    id: c.id,
    channelType: c.channelType,
    topicName: c.topicName,
    namespace: c.namespace,
    tableName: c.tableName,
    meta: c.meta || {},
    enabled: c.enabled !== false,
  }
}

/** OrchestrationDefinition -> stable shape; definition body kept verbatim. */
function normalizeOrchestration(o) {
  if (!o) return null
  const def = o.definition || {}
  return {
    id: o.id,
    name: o.name || o.id,
    version: num(o.version) ?? 1,
    enabled: !!o.enabled,
    createdBy: o.createdBy,
    createdAt: o.createdAt,
    updatedAt: o.updatedAt,
    componentIds: def.componentIds || [],
    layerOrder: def.layerOrder || [],
    schedule: def.schedule || null,
    definition: def,
  }
}

/** GraphView envelope (same as topology) + a violations[] array (docs/04 §6). */
function normalizeGraph(g) {
  const base = normalizeTopology(g)
  // Carry the per-node `ports` + capability through (normalizeTopology drops
  // unknown fields), and the top-level violations[].
  const nodes = (g?.nodes || []).map((n, i) => ({
    ...base.nodes[i],
    ports: Array.isArray(n.ports) ? n.ports : [],
    capability: n.capability,
    typeId: n.typeId,
    channel: !!n.channel,
    dataKind: n.dataKind,
  }))
  const edges = (g?.edges || []).map(e => ({
    id: e.id || `${e.source}->${e.target}`,
    source: e.source,
    target: e.target,
    label: e.label,
    dataKind: e.dataKind,
    identity: e.identity,
    typingViolation: !!e.typingViolation,
    violatedRule: e.violatedRule,
  }))
  return {
    ...base,
    nodes,
    edges,
    violations: Array.isArray(g?.violations) ? g.violations : [],
    order: Array.isArray(g?.order) ? g.order : [],
  }
}

/** OrchestrationRun[] (+ steps) -> run-history rows. */
function normalizeRuns(list) {
  const arr = Array.isArray(list) ? list : []
  return {
    runs: arr.map(r => ({
      id: r.id,
      orchestrationId: r.orchestrationId,
      version: num(r.version),
      state: r.state, // PENDING|RUNNING|COMPLETED|FAILED|CANCELLED
      startedAt: r.startedAt,
      finishedAt: r.finishedAt,
      triggeredBy: r.triggeredBy,
      error: r.error,
      steps: (r.steps || []).map(s => ({
        id: s.id,
        componentId: s.componentId,
        ordinal: num(s.ordinal),
        state: s.state, // PENDING|STARTED|DONE|FAILED|SKIPPED
        attempt: num(s.attempt),
        submissionId: s.submissionId,
        startedAt: s.startedAt,
        finishedAt: s.finishedAt,
        error: s.error,
      })),
    })),
  }
}

/**
 * pipelineApi — RTK Query slice for the control-plane-api backend.
 *
 * Polling: getTopology 60s, getStatus 2s, everything else opt-in via
 * pollingInterval. Tag invalidation lets mutations refetch automatically.
 */
export const pipelineApi = createApi({
  reducerPath: 'pipelineApi',
  baseQuery: axiosBaseQuery(),
  tagTypes: [
    'Topology',
    'CustomTopology',
    'Status',
    'Jobs',
    'Tables',
    'Snapshots',
    'Kafka',
    'Query',
    'Metrics',
    'NodeBatches',
    'NodeErrors',
    'NodeLogs',
    'Events',
    'Transforms',
    'ComponentType',
    'Component',
    'Channel',
    'Orchestration',
    'OrchestrationRuns',
    'Graph',
  ],
  endpoints: build => ({
    // --- Pipeline view ----------------------------------------------------
    getTopology: build.query({
      query: () => ({ url: '/pipeline/topology', method: 'GET' }),
      transformResponse: normalizeTopology,
      providesTags: ['Topology'],
      keepUnusedDataFor: 120,
    }),

    // --- Customize DAG: server-persisted topology overlay -----------------
    // The base topology above is read-only; this overlay (added/removed/renamed
    // nodes + edges) is merged on top of it in the UI. Mutations invalidate the
    // tag so getCustomTopology refetches the authoritative saved overlay.
    getCustomTopology: build.query({
      query: () => ({ url: '/pipeline/topology/custom', method: 'GET' }),
      transformResponse: normalizeOverlay,
      providesTags: ['CustomTopology'],
      keepUnusedDataFor: 120,
    }),
    saveCustomTopology: build.mutation({
      query: overlay => ({
        url: '/pipeline/topology/custom',
        method: 'PUT',
        data: overlay || {},
      }),
      transformResponse: normalizeOverlay,
      invalidatesTags: ['CustomTopology'],
    }),
    resetCustomTopology: build.mutation({
      query: () => ({ url: '/pipeline/topology/custom', method: 'DELETE' }),
      invalidatesTags: ['CustomTopology'],
    }),
    getStatus: build.query({
      query: () => ({ url: '/pipeline/status', method: 'GET' }),
      transformResponse: normalizeStatus,
      providesTags: ['Status'],
      keepUnusedDataFor: 30,
    }),
    getNodeBatches: build.query({
      query: ({ nodeId, limit = 25 }) => ({
        url: `/pipeline/nodes/${encodeURIComponent(nodeId)}/batches`,
        method: 'GET',
        params: { limit },
      }),
      transformResponse: normalizeBatches,
      providesTags: (_r, _e, { nodeId }) => [
        { type: 'NodeBatches', id: nodeId },
      ],
    }),
    getNodeErrors: build.query({
      query: ({ nodeId }) => ({
        url: `/pipeline/nodes/${encodeURIComponent(nodeId)}/errors`,
        method: 'GET',
      }),
      transformResponse: normalizeErrors,
      providesTags: (_r, _e, { nodeId }) => [
        { type: 'NodeErrors', id: nodeId },
      ],
    }),
    // Live job-log tail for a (spark/service) node — the Logs tab polls this
    // (~3s) while open. Backend resolves nodeId→container and runs `docker logs`;
    // it always returns 200 (empty lines + a `note` when the container is down).
    getNodeLogs: build.query({
      query: ({ nodeId, tail = 200 }) => ({
        url: `/pipeline/nodes/${encodeURIComponent(nodeId)}/logs`,
        method: 'GET',
        params: { tail },
      }),
      transformResponse: normalizeLogs,
      providesTags: (_r, _e, { nodeId }) => [{ type: 'NodeLogs', id: nodeId }],
    }),
    getMetricsSeries: build.query({
      query: ({ nodeId, metric = 'rowsPerSec' }) => ({
        url: '/metrics/series',
        method: 'GET',
        params: { node: nodeId, metric },
      }),
      transformResponse: normalizeSeries,
      providesTags: (_r, _e, { nodeId, metric }) => [
        { type: 'Metrics', id: `${nodeId}::${metric}` },
      ],
    }),

    // --- Activity feed (drives push notifications) -----------------------
    getEvents: build.query({
      query: ({ since, types } = {}) => ({
        url: '/events',
        method: 'GET',
        params: {
          ...(since ? { since } : {}),
          ...(types ? { types } : {}),
        },
      }),
      // EventDto already matches what the notification middleware expects
      // (id, ts, type, severity, category, node, title, detail, dedupeKey). The
      // new category/dedupeKey fields pass straight through (the middleware +
      // notification center read them); no normalizer needed. Keep as-is.
      providesTags: ['Events'],
      keepUnusedDataFor: 5,
    }),

    // Thin badge summary for the bell — same /events filter window, but the
    // server pre-aggregates counts so the badge can be correct before (and
    // independent of) the full /events poll. Shape:
    //   { since, total, counts:{error,success,warning,info}, latestTs }
    // Shares the 'Events' tag so a manual refresh re-pulls it too.
    getEventsSummary: build.query({
      query: ({ since, types } = {}) => ({
        url: '/events/summary',
        method: 'GET',
        params: {
          ...(since ? { since } : {}),
          ...(types ? { types } : {}),
        },
      }),
      providesTags: ['Events'],
      keepUnusedDataFor: 5,
    }),

    // --- Tables (Iceberg via Trino) --------------------------------------
    getTables: build.query({
      query: ({ layer } = {}) => ({
        url: '/tables',
        method: 'GET',
        params: layer && layer !== 'all' ? { layer } : {},
      }),
      transformResponse: list => ({
        tables: (Array.isArray(list) ? list : [])
          .map(normalizeTable)
          .filter(Boolean),
      }),
      providesTags: ['Tables'],
    }),
    getTable: build.query({
      query: ({ namespace, table }) => ({
        url: `/tables/${encodeURIComponent(namespace)}/${encodeURIComponent(table)}`,
        method: 'GET',
      }),
      transformResponse: normalizeTable,
      providesTags: (_r, _e, { namespace, table }) => [
        { type: 'Tables', id: `${namespace}.${table}` },
      ],
    }),
    getTableSample: build.query({
      query: ({ namespace, table, limit = 100 }) => ({
        url: `/tables/${encodeURIComponent(namespace)}/${encodeURIComponent(table)}/sample`,
        method: 'GET',
        params: { limit },
      }),
      transformResponse: normalizeQuery,
    }),
    getSnapshots: build.query({
      query: ({ namespace, table }) => ({
        url: `/tables/${encodeURIComponent(namespace)}/${encodeURIComponent(table)}/snapshots`,
        method: 'GET',
      }),
      transformResponse: normalizeSnapshots,
      providesTags: (_r, _e, { namespace, table }) => [
        { type: 'Snapshots', id: `${namespace}.${table}` },
      ],
    }),

    // --- SQL console (Trino) ---------------------------------------------
    executeQuery: build.mutation({
      query: ({ sql, limit = 100, asOfSnapshotId } = {}) => ({
        url: '/query',
        method: 'POST',
        data: {
          sql,
          limit,
          catalog: 'lakehouse',
          ...(asOfSnapshotId ? { asOfSnapshotId } : {}),
        },
      }),
      transformResponse: normalizeQuery,
      invalidatesTags: ['Query'],
    }),

    // Live schema (catalog→schema→table→columns) for in-editor autocomplete.
    // One information_schema.columns query; cached + refreshed on the Tables tag.
    getQuerySchema: build.query({
      query: () => ({
        url: '/query',
        method: 'POST',
        data: {
          sql:
            'SELECT table_schema, table_name, column_name, data_type ' +
            'FROM lakehouse.information_schema.columns ' +
            "WHERE table_schema IN ('bronze','silver','gold') " +
            'ORDER BY table_schema, table_name, ordinal_position',
          limit: 10000,
          catalog: 'lakehouse',
        },
      }),
      transformResponse: buildQuerySchema,
      providesTags: ['Tables'],
    }),

    // --- Transform Builder (no-code TransformDefinition CRUD) -------------
    // The control-plane-api exposes /transform-definitions; the DTO is already
    // the stable camelCase shape the builder consumes, so (like /events) no
    // normalizer is needed. Mutations invalidate the 'Transforms' tag so the
    // list + any open definition refetch. Mirrors the topology-custom CRUD.
    getTransforms: build.query({
      query: ({ layer } = {}) => ({
        url: '/transform-definitions',
        method: 'GET',
        params: layer && layer !== 'all' ? { layer } : {},
      }),
      transformResponse: list => ({
        transforms: Array.isArray(list) ? list : [],
      }),
      providesTags: ['Transforms'],
    }),
    getTransform: build.query({
      query: ({ id }) => ({
        url: `/transform-definitions/${encodeURIComponent(id)}`,
        method: 'GET',
      }),
      providesTags: (_r, _e, { id }) => [{ type: 'Transforms', id }],
    }),
    saveTransform: build.mutation({
      // No id → create (POST); id present → update (PUT). The definition body
      // is the full TransformDefinition JSON built by the editor.
      query: ({ id, definition }) =>
        id
          ? {
              url: `/transform-definitions/${encodeURIComponent(id)}`,
              method: 'PUT',
              data: definition,
            }
          : {
              url: '/transform-definitions',
              method: 'POST',
              data: definition,
            },
      invalidatesTags: (_r, _e, { id }) =>
        id ? ['Transforms', { type: 'Transforms', id }] : ['Transforms'],
    }),
    deleteTransform: build.mutation({
      query: ({ id }) => ({
        url: `/transform-definitions/${encodeURIComponent(id)}`,
        method: 'DELETE',
      }),
      invalidatesTags: ['Transforms'],
    }),

    // --- Generic orchestration: component-type catalog (pluggable palette) --
    // Replaces the hardcoded NODE_PALETTE. AddNodeDialog + NodeSettingsPanel +
    // the validator slot-rules all read this at runtime (docs/04 §2.4, §7.3).
    getComponentTypes: build.query({
      query: () => ({
        url: '/orchestration/component-types',
        method: 'GET',
      }),
      transformResponse: normalizeComponentTypes,
      providesTags: ['ComponentType'],
    }),
    getComponentType: build.query({
      query: ({ id }) => ({
        url: `/orchestration/component-types/${encodeURIComponent(id)}`,
        method: 'GET',
      }),
      transformResponse: normalizeComponentTypes,
      providesTags: (_r, _e, { id }) => [{ type: 'ComponentType', id }],
    }),
    saveComponentType: build.mutation({
      // No id → create (POST); id present → update (PUT). The type-authoring
      // modal POSTs a brand-new ComponentType with zero frontend edits.
      query: ({ id, type }) =>
        id
          ? {
              url: `/orchestration/component-types/${encodeURIComponent(id)}`,
              method: 'PUT',
              data: type,
            }
          : {
              url: '/orchestration/component-types',
              method: 'POST',
              data: type,
            },
      invalidatesTags: ['ComponentType'],
    }),
    deleteComponentType: build.mutation({
      query: ({ id }) => ({
        url: `/orchestration/component-types/${encodeURIComponent(id)}`,
        method: 'DELETE',
      }),
      invalidatesTags: ['ComponentType'],
    }),

    // --- Generic orchestration: component (capability) instances -----------
    getComponents: build.query({
      query: ({ kind } = {}) => ({
        url: '/orchestration/components',
        method: 'GET',
        params: kind ? { kind } : {},
      }),
      transformResponse: list => ({
        components: (Array.isArray(list) ? list : [])
          .map(normalizeComponent)
          .filter(Boolean),
      }),
      providesTags: ['Component'],
    }),
    getComponent: build.query({
      query: ({ id }) => ({
        url: `/orchestration/components/${encodeURIComponent(id)}`,
        method: 'GET',
      }),
      transformResponse: normalizeComponent,
      providesTags: (_r, _e, { id }) => [{ type: 'Component', id }],
    }),
    saveComponent: build.mutation({
      // Server validates R1–R7 on write and 400s with a structured violations[].
      query: ({ id, component }) =>
        id
          ? {
              url: `/orchestration/components/${encodeURIComponent(id)}`,
              method: 'PUT',
              data: component,
            }
          : {
              url: '/orchestration/components',
              method: 'POST',
              data: component,
            },
      // Capability edits change the derived graph → also bust Graph.
      invalidatesTags: ['Component', 'Graph'],
    }),
    deleteComponent: build.mutation({
      query: ({ id }) => ({
        url: `/orchestration/components/${encodeURIComponent(id)}`,
        method: 'DELETE',
      }),
      invalidatesTags: ['Component', 'Graph'],
    }),

    // --- Generic orchestration: typed channels (topics + tables) -----------
    getChannels: build.query({
      query: ({ type } = {}) => ({
        url: '/orchestration/channels',
        method: 'GET',
        params: type ? { type } : {},
      }),
      transformResponse: list => ({
        channels: (Array.isArray(list) ? list : [])
          .map(normalizeChannel)
          .filter(Boolean),
      }),
      providesTags: ['Channel'],
    }),
    saveChannel: build.mutation({
      query: ({ id, channel }) =>
        id
          ? {
              url: `/orchestration/channels/${encodeURIComponent(id)}`,
              method: 'PUT',
              data: channel,
            }
          : {
              url: '/orchestration/channels',
              method: 'POST',
              data: channel,
            },
      invalidatesTags: ['Channel', 'Graph'],
    }),
    deleteChannel: build.mutation({
      query: ({ id }) => ({
        url: `/orchestration/channels/${encodeURIComponent(id)}`,
        method: 'DELETE',
      }),
      invalidatesTags: ['Channel', 'Graph'],
    }),

    // --- Generic orchestration: named, versioned compositions --------------
    // Modeled 1:1 on the transform-definition CRUD above (docs/04 §7.4).
    getOrchestrations: build.query({
      query: ({ enabled } = {}) => ({
        url: '/orchestrations',
        method: 'GET',
        params: enabled === undefined ? {} : { enabled },
      }),
      transformResponse: list => ({
        orchestrations: (Array.isArray(list) ? list : [])
          .map(normalizeOrchestration)
          .filter(Boolean),
      }),
      providesTags: ['Orchestration'],
    }),
    getOrchestration: build.query({
      query: ({ id }) => ({
        url: `/orchestrations/${encodeURIComponent(id)}`,
        method: 'GET',
      }),
      transformResponse: normalizeOrchestration,
      providesTags: (_r, _e, { id }) => [{ type: 'Orchestration', id }],
    }),
    saveOrchestration: build.mutation({
      // POST runs the full validate → 400 on BLOCK violations server-side.
      query: ({ id, orchestration }) =>
        id
          ? {
              url: `/orchestrations/${encodeURIComponent(id)}`,
              method: 'PUT',
              data: orchestration,
            }
          : {
              url: '/orchestrations',
              method: 'POST',
              data: orchestration,
            },
      invalidatesTags: (_r, _e, { id }) =>
        id
          ? ['Orchestration', 'Graph', { type: 'Orchestration', id }]
          : ['Orchestration', 'Graph'],
    }),
    deleteOrchestration: build.mutation({
      query: ({ id }) => ({
        url: `/orchestrations/${encodeURIComponent(id)}`,
        method: 'DELETE',
      }),
      invalidatesTags: ['Orchestration', 'Graph'],
    }),
    // Pre-check: returns { violations[] } without persisting (docs/04 §6).
    validateOrchestration: build.mutation({
      query: ({ id }) => ({
        url: `/orchestrations/${encodeURIComponent(id)}/validate`,
        method: 'POST',
      }),
      transformResponse: r => ({
        violations: Array.isArray(r?.violations) ? r.violations : [],
        ok: !!r?.ok,
      }),
    }),
    runOrchestration: build.mutation({
      query: ({ id }) => ({
        url: `/orchestrations/${encodeURIComponent(id)}/run`,
        method: 'POST',
        data: { triggeredBy: 'ui' },
      }),
      invalidatesTags: (_r, _e, { id }) => [
        'Jobs',
        'Status',
        'OrchestrationRuns',
        { type: 'OrchestrationRuns', id },
      ],
    }),
    stopOrchestration: build.mutation({
      query: ({ id }) => ({
        url: `/orchestrations/${encodeURIComponent(id)}/stop`,
        method: 'POST',
        data: { triggeredBy: 'ui' },
      }),
      invalidatesTags: (_r, _e, { id }) => [
        'Jobs',
        'Status',
        'OrchestrationRuns',
        { type: 'OrchestrationRuns', id },
      ],
    }),
    getOrchestrationRuns: build.query({
      query: ({ id }) => ({
        url: `/orchestrations/${encodeURIComponent(id)}/runs`,
        method: 'GET',
      }),
      transformResponse: normalizeRuns,
      providesTags: (_r, _e, { id }) => [{ type: 'OrchestrationRuns', id }],
    }),

    // --- Derived graph (generic replacement for the static topology) -------
    // Same envelope as pipeline/topology + a violations[] array. Edges are
    // DERIVED; node ids match status so the existing 2s overlay keeps working.
    getOrchestrationGraph: build.query({
      query: ({ orchestrationId } = {}) => ({
        url: '/orchestration/graph',
        method: 'GET',
        params: orchestrationId ? { orchestrationId } : {},
      }),
      transformResponse: normalizeGraph,
      providesTags: ['Graph'],
      keepUnusedDataFor: 120,
    }),

    // --- Jobs (Spark Master REST) ----------------------------------------
    getJobs: build.query({
      query: () => ({ url: '/jobs', method: 'GET' }),
      transformResponse: normalizeJobs,
      providesTags: ['Jobs'],
    }),
    jobAction: build.mutation({
      // action in { start, stop, restart, pause }
      query: ({ jobId, action }) => ({
        url: `/jobs/${encodeURIComponent(jobId)}/${action}`,
        method: 'POST',
        data: { action, submittedBy: 'ui' },
      }),
      invalidatesTags: ['Jobs', 'Status'],
    }),

    // --- Ingestion replay (producer-svc) ---------------------------------
    replayIngest: build.mutation({
      query: ({ datasetId, datasetVersion, s3Path, ingestMode } = {}) => ({
        url: '/ingest/replay',
        method: 'POST',
        data: {
          datasetId,
          datasetVersion,
          s3Path,
          ingestMode: ingestMode || 'full_snapshot',
          requestedBy: 'ui',
        },
      }),
      invalidatesTags: ['Status', 'Kafka'],
    }),

    // --- Kafka inspector --------------------------------------------------
    getKafkaTopics: build.query({
      query: () => ({ url: '/kafka/topics', method: 'GET' }),
      transformResponse: normalizeTopics,
      providesTags: ['Kafka'],
    }),
    peekTopic: build.query({
      query: ({ topic, limit = 25 }) => ({
        url: `/kafka/topics/${encodeURIComponent(topic)}/peek`,
        method: 'GET',
        params: { limit },
      }),
      transformResponse: normalizePeek,
    }),
    getTopicLag: build.query({
      query: ({ topic }) => ({
        url: `/kafka/topics/${encodeURIComponent(topic)}/lag`,
        method: 'GET',
      }),
      transformResponse: normalizeLag,
      providesTags: (_r, _e, { topic }) => [{ type: 'Kafka', id: `${topic}.lag` }],
    }),
    getTopic: build.query({
      query: ({ topic }) => ({
        url: `/kafka/topics/${encodeURIComponent(topic)}`,
        method: 'GET',
      }),
      transformResponse: t => (t ? normalizeTopics([t]).topics[0] : null),
      providesTags: (_r, _e, { topic }) => [{ type: 'Kafka', id: topic }],
    }),
  }),
})

export const POLL_INTERVALS = {
  FAST: FAST_POLL,
  TOPOLOGY: TOPOLOGY_POLL,
  LOGS: LOGS_POLL,
}

export const {
  useGetTopologyQuery,
  useGetCustomTopologyQuery,
  useSaveCustomTopologyMutation,
  useResetCustomTopologyMutation,
  useGetStatusQuery,
  useGetNodeBatchesQuery,
  useGetNodeErrorsQuery,
  useGetNodeLogsQuery,
  useGetMetricsSeriesQuery,
  useGetEventsQuery,
  useGetEventsSummaryQuery,
  useGetTablesQuery,
  useGetTableQuery,
  useGetTableSampleQuery,
  useGetSnapshotsQuery,
  useExecuteQueryMutation,
  useGetQuerySchemaQuery,
  useGetTransformsQuery,
  useGetTransformQuery,
  useSaveTransformMutation,
  useDeleteTransformMutation,
  // generic orchestration
  useGetComponentTypesQuery,
  useGetComponentTypeQuery,
  useSaveComponentTypeMutation,
  useDeleteComponentTypeMutation,
  useGetComponentsQuery,
  useGetComponentQuery,
  useSaveComponentMutation,
  useDeleteComponentMutation,
  useGetChannelsQuery,
  useSaveChannelMutation,
  useDeleteChannelMutation,
  useGetOrchestrationsQuery,
  useGetOrchestrationQuery,
  useSaveOrchestrationMutation,
  useDeleteOrchestrationMutation,
  useValidateOrchestrationMutation,
  useRunOrchestrationMutation,
  useStopOrchestrationMutation,
  useGetOrchestrationRunsQuery,
  useGetOrchestrationGraphQuery,
  useGetJobsQuery,
  useJobActionMutation,
  useReplayIngestMutation,
  useGetKafkaTopicsQuery,
  usePeekTopicQuery,
  useGetTopicLagQuery,
  useGetTopicQuery,
} = pipelineApi
