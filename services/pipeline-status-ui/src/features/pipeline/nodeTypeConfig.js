// nodeTypeConfig — the single, data-driven registry that makes the DAG editor
// "node-type-aware". Every node `type` maps to:
//
//   { label, group, icon, drilldownTabs[], settingsFields[], capabilities{} }
//
// The drilldown drawer (PipelineDrilldownDrawer) renders ONLY the tabs listed
// in `drilldownTabs`, and the per-node Settings panel (NodeSettingsPanel)
// renders ONLY the fields in `settingsFields`. This is what guarantees a Spark
// streaming node shows Logs / Spark UI / Job control / Settings — and NOT the
// Iceberg Schema/Snapshots tabs — while a table node keeps its table tabs.
//
// Pure data + helpers; NO design imports (no @mui/*, no @xyflow/*). The drawer
// and settings panel import this and switch on the returned descriptors.

// ---------------------------------------------------------------------------
// Tab + field id vocabularies (string constants so the renderers can switch).
// ---------------------------------------------------------------------------

/** Drilldown tab ids. Renderers in PipelineDrilldownDrawer map these → panels. */
export const TAB = {
  // spark / streaming
  LOGS: 'logs',
  SPARK_UI: 'sparkUi',
  JOB_CONTROL: 'jobControl',
  SETTINGS: 'settings',
  EDIT_TRANSFORM: 'editTransform', // silver/gold transformers → Transform Builder
  // iceberg table
  SCHEMA: 'schema',
  SAMPLE: 'sample',
  SNAPSHOTS: 'snapshots',
  BATCHES: 'batches',
  // kafka
  KAFKA_CONFIG: 'kafkaConfig',
  KAFKA_LAG: 'kafkaLag',
  KAFKA_PEEK: 'kafkaPeek',
  // trino
  TRINO_QUERIES: 'trinoQueries',
  TRINO_CONN: 'trinoConnection',
  // generic
  ERRORS: 'errors',
  OVERVIEW: 'overview',
}

/** Settings field types understood by NodeSettingsPanel. */
export const FIELD = {
  TEXT: 'text',
  NUMBER: 'number',
  SELECT: 'select',
}

// ---------------------------------------------------------------------------
// Reusable settings-field descriptors for Spark Structured Streaming nodes.
// These persist to overlay node `meta` (see NodeSettingsPanel + topologyOverlay).
// ---------------------------------------------------------------------------

const SPARK_STREAM_FIELDS = [
  {
    key: 'triggerInterval',
    label: 'Trigger interval',
    type: FIELD.TEXT,
    placeholder: '10 seconds',
    help: 'ProcessingTime trigger for the streaming query (e.g. "10 seconds", "1 minute").',
  },
  {
    key: 'maxOffsetsPerTrigger',
    label: 'Max offsets / trigger',
    type: FIELD.NUMBER,
    placeholder: '100000',
    help: 'Rate limit for Kafka sources — max records pulled per micro-batch.',
  },
  {
    key: 'maxFilesPerTrigger',
    label: 'Max files / trigger',
    type: FIELD.NUMBER,
    placeholder: '1000',
    help: 'Rate limit for file/Iceberg sources — max files read per micro-batch.',
  },
  {
    key: 'checkpointLocation',
    label: 'Checkpoint location',
    type: FIELD.TEXT,
    placeholder: 's3a://warehouse/_checkpoints/<job>',
    help: 'Structured Streaming checkpoint dir. Changing this restarts state from empty.',
  },
]

// Spark nodes all share the same tab set + capabilities; only label/group differ.
const sparkType = (label, group) => ({
  label,
  group,
  icon: 'spark_streaming',
  isSpark: true,
  drilldownTabs: [TAB.LOGS, TAB.SPARK_UI, TAB.JOB_CONTROL, TAB.SETTINGS, TAB.ERRORS],
  settingsFields: SPARK_STREAM_FIELDS,
  capabilities: {
    logs: true,
    sparkUi: true,
    jobControl: true, // Start / Stop / Restart via /jobs/{id}/{action}
    settings: true,
    table: false,
  },
})

// Silver/Gold transformer nodes are Spark nodes that ALSO own a no-code
// TransformDefinition — they get an extra "Edit transform" tab linking to the
// Transform Builder (/transforms/<namespace.table>?layer=<layer>).
const transformerType = (label, group) => {
  const base = sparkType(label, group)
  return {
    ...base,
    isTransformer: true,
    drilldownTabs: [
      TAB.EDIT_TRANSFORM,
      TAB.LOGS,
      TAB.SPARK_UI,
      TAB.JOB_CONTROL,
      TAB.SETTINGS,
      TAB.ERRORS,
    ],
  }
}

const ICEBERG_TABLE_FIELDS = [
  {
    key: 'note',
    label: 'Operator note',
    type: FIELD.TEXT,
    placeholder: 'Free-form note shown to operators',
    help: 'Annotation persisted on the node (does not change the underlying table).',
  },
]

const tableType = (label, group) => ({
  label,
  group,
  icon: 'table',
  isTable: true,
  drilldownTabs: [TAB.SCHEMA, TAB.SAMPLE, TAB.SNAPSHOTS, TAB.BATCHES],
  settingsFields: ICEBERG_TABLE_FIELDS,
  capabilities: {
    logs: false,
    sparkUi: false,
    jobControl: false,
    settings: true,
    table: true, // needs data.namespace + data.table
  },
})

// ---------------------------------------------------------------------------
// The registry. Keys are node `type` strings carried by topology.json /
// overlay nodes. Anything not found here falls back to FALLBACK_CONFIG below.
// ---------------------------------------------------------------------------

export const NODE_TYPE_CONFIG = {
  // --- producer / service (Java app; has logs + a service UI, no Iceberg) ----
  producer: {
    label: 'Producer service',
    group: 'producer',
    icon: 'service',
    isSpark: true, // streaming-style: it has live logs + a control surface
    drilldownTabs: [TAB.LOGS, TAB.SPARK_UI, TAB.JOB_CONTROL, TAB.ERRORS],
    settingsFields: [
      {
        key: 'pollIntervalMs',
        label: 'Drop-poll interval (ms)',
        type: FIELD.NUMBER,
        placeholder: '5000',
        help: 'How often the drop-watcher scans the landing zone.',
      },
    ],
    capabilities: {
      logs: true,
      sparkUi: true, // labelled "Service UI" for non-spark, see drawer
      jobControl: true,
      settings: true,
      table: false,
    },
  },

  // --- Spark streaming transformers / ingestors ------------------------------
  bronze_ingestor: sparkType('Bronze ingestor', 'bronze'),
  silver_transformer: transformerType('Silver transformer', 'silver'),
  gold_transformer: transformerType('Gold transformer', 'gold'),
  maintenance: sparkType('Maintenance job', 'other'),

  // --- Iceberg tables --------------------------------------------------------
  bronze_table: tableType('Bronze table', 'bronze'),
  silver_table: tableType('Silver table', 'silver'),
  gold_table: tableType('Gold table', 'gold'),

  // --- Kafka topic -----------------------------------------------------------
  kafka_topic: {
    label: 'Kafka topic',
    group: 'producer',
    icon: 'topic',
    isKafka: true,
    drilldownTabs: [TAB.KAFKA_CONFIG, TAB.KAFKA_LAG, TAB.KAFKA_PEEK],
    settingsFields: [
      {
        key: 'topic',
        label: 'Topic name',
        type: FIELD.TEXT,
        placeholder: 'ingest.events.<dataset>',
        help: 'Kafka topic this node represents (drives lag + peek).',
      },
      {
        key: 'partitions',
        label: 'Partitions',
        type: FIELD.NUMBER,
        placeholder: '3',
        help: 'Informational — partition count for display.',
      },
    ],
    capabilities: {
      logs: false,
      sparkUi: false,
      jobControl: false,
      settings: true,
      kafka: true, // needs data.topic
    },
  },

  // --- Trino -----------------------------------------------------------------
  trino: {
    label: 'Trino',
    group: 'trino',
    icon: 'trino',
    isTrino: true,
    drilldownTabs: [TAB.TRINO_QUERIES, TAB.TRINO_CONN],
    settingsFields: [
      {
        key: 'catalog',
        label: 'Catalog',
        type: FIELD.TEXT,
        placeholder: 'lakehouse',
        help: 'Default Trino catalog used by the SQL console.',
      },
    ],
    capabilities: {
      logs: false,
      sparkUi: false,
      jobControl: false,
      settings: true,
      trino: true,
    },
  },

  // --- Source (landing zone) -------------------------------------------------
  source: {
    label: 'Source',
    group: 'producer',
    icon: 'source',
    drilldownTabs: [TAB.OVERVIEW],
    settingsFields: [
      {
        key: 'path',
        label: 'Landing path',
        type: FIELD.TEXT,
        placeholder: 's3a://landing/incoming/',
        help: 'Where new drops are picked up.',
      },
    ],
    capabilities: { settings: true },
  },
}

/** Fallback for custom/palette nodes or unknown types — a safe generic config. */
export const FALLBACK_CONFIG = {
  label: 'Node',
  group: 'other',
  icon: 'circle',
  drilldownTabs: [TAB.OVERVIEW, TAB.ERRORS],
  settingsFields: [
    {
      key: 'note',
      label: 'Operator note',
      type: FIELD.TEXT,
      placeholder: 'Free-form note',
      help: 'Annotation persisted on the node.',
    },
  ],
  capabilities: { settings: true },
}

// ---------------------------------------------------------------------------
// Resolution helpers
// ---------------------------------------------------------------------------

/**
 * Resolve a node's type key. Prefers the explicit `type` (topology.json /
 * overlay), then a few `kind` fallbacks so legacy nodes still get a sensible
 * config. Returns a string key into NODE_TYPE_CONFIG (or undefined).
 */
export function resolveTypeKey(node) {
  const data = node?.data || node || {}
  if (data.type && NODE_TYPE_CONFIG[data.type]) return data.type

  // Derive a *_transformer / *_ingestor catch-all from a raw type string.
  if (typeof data.type === 'string') {
    if (/_transformer$/.test(data.type)) return 'silver_transformer'
    if (/_ingestor$/.test(data.type)) return 'bronze_ingestor'
  }

  // Fall back from the coarse `kind`.
  switch (data.kind) {
    case 'spark_streaming':
    case 'spark_batch':
      return 'silver_transformer'
    case 'table':
      return 'bronze_table'
    case 'topic':
      return 'kafka_topic'
    case 'query':
      return 'trino'
    case 'source':
      return 'source'
    case 'service':
      return 'producer'
    default:
      return undefined
  }
}

/** The config descriptor for a node (never null — falls back to FALLBACK_CONFIG). */
export function configForNode(node) {
  const key = resolveTypeKey(node)
  return (key && NODE_TYPE_CONFIG[key]) || FALLBACK_CONFIG
}

/** Convenience predicate: does this node back a Spark/streaming job? */
export function isSparkNode(node) {
  return !!configForNode(node).isSpark
}

/** Convenience predicate: does this node back an Iceberg table? */
export function isTableNode(node) {
  return !!configForNode(node).isTable
}
