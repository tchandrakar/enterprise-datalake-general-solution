import PropTypes from 'prop-types'
import { useNavigate } from 'react-router-dom'

import {
  Box,
  Button,
  DataGrid,
  EmptyState,
  Icon,
  SideDrawer,
  SnapshotChip,
  StatusPill,
  Stack,
  Tabbed,
  Typography,
} from '../../components/ui'
import {
  useGetNodeBatchesQuery,
  useGetNodeErrorsQuery,
  useGetSnapshotsQuery,
  useGetTableQuery,
  useGetTableSampleQuery,
  POLL_INTERVALS,
} from '../../redux/services/pipelineApi'
import {
  formatNumber,
  formatRelativeTime,
  shortenId,
} from '../../utils/formatters'
import { TAB, configForNode } from './nodeTypeConfig'
import NodeSettingsPanel from './NodeSettingsPanel'
import {
  KafkaConfigTab,
  KafkaLagTab,
  KafkaPeekTab,
} from './drilldown/KafkaTabs'
import { LogsTab } from './drilldown/LogsTab'
import { JobControlTab } from './drilldown/JobControlTab'
import { SparkUiTab } from './drilldown/SparkUiTab'
import { TrinoConnectionTab, TrinoQueriesTab } from './drilldown/TrinoTabs'

/**
 * PipelineDrilldownDrawer — opens on the right when a DAG node is clicked. It is
 * now fully NODE-TYPE-AWARE: the set of tabs is driven entirely by
 * nodeTypeConfig[node.type] (see ./nodeTypeConfig). The CRITICAL correction is
 * that Spark/streaming nodes (producer, *_ingestor, *_transformer, maintenance)
 * show Logs + Spark UI + Job control + Settings — NOT the Iceberg Schema/Snapshot
 * tabs — while Iceberg table nodes keep Schema / Sample / Snapshots / Batches.
 *
 *   spark/streaming → Logs · Spark UI · Job control · Settings · Errors
 *   iceberg table   → Schema · Sample rows · Snapshots · Recent batches
 *   kafka topic     → Config · Consumer lag · Peek messages
 *   trino           → Recent queries · Connection info
 *
 * @xyflow/react is not used here; design comes only from components/ui.
 */

// ---------------------------------------------------------------------------
// Iceberg table tabs (unchanged behavior — kept for *_table node types).
// ---------------------------------------------------------------------------

const batchColumns = [
  { field: 'batchId', headerName: 'Batch', minWidth: 110, flex: 0.7 },
  {
    field: 'rowsIn',
    headerName: 'Rows in',
    minWidth: 100,
    flex: 0.5,
    valueFormatter: v => formatNumber(v),
  },
  {
    field: 'rowsOut',
    headerName: 'Rows out',
    minWidth: 100,
    flex: 0.5,
    valueFormatter: v => formatNumber(v),
  },
  {
    field: 'durationMs',
    headerName: 'Duration',
    minWidth: 100,
    flex: 0.5,
    valueFormatter: v => (v === null || v === undefined ? '—' : `${v} ms`),
  },
  {
    field: 'state',
    headerName: 'State',
    minWidth: 110,
    flex: 0.6,
    renderCell: ({ value }) => <StatusPill status={value} size="small" />,
  },
  {
    field: 'finishedAt',
    headerName: 'Finished',
    minWidth: 120,
    flex: 0.7,
    valueFormatter: v => formatRelativeTime(v),
  },
]

const errorColumns = [
  {
    field: 'when',
    headerName: 'When',
    minWidth: 120,
    flex: 0.6,
    valueFormatter: v => formatRelativeTime(v),
  },
  {
    field: 'level',
    headerName: 'Level',
    minWidth: 100,
    flex: 0.5,
    renderCell: ({ value }) => <StatusPill status={value} size="small" />,
  },
  { field: 'message', headerName: 'Message', minWidth: 240, flex: 2 },
]

const snapshotColumns = [
  {
    field: 'snapshotId',
    headerName: 'Snapshot',
    minWidth: 140,
    flex: 0.7,
    renderCell: ({ value }) => <SnapshotChip snapshotId={value} />,
  },
  {
    field: 'parentId',
    headerName: 'Parent',
    minWidth: 120,
    flex: 0.6,
    valueFormatter: v => shortenId(v),
  },
  { field: 'operation', headerName: 'Op', minWidth: 100, flex: 0.4 },
  {
    field: 'addedRecords',
    headerName: 'Added rows',
    minWidth: 110,
    flex: 0.5,
    valueFormatter: v => formatNumber(v),
  },
  {
    field: 'addedDataFiles',
    headerName: 'Data files',
    minWidth: 100,
    flex: 0.4,
    valueFormatter: v => formatNumber(v),
  },
  {
    field: 'committedAt',
    headerName: 'Committed',
    minWidth: 120,
    flex: 0.6,
    valueFormatter: v => formatRelativeTime(v),
  },
]

function BatchesTab({ nodeId }) {
  const { data, isFetching } = useGetNodeBatchesQuery(
    { nodeId, limit: 25 },
    { pollingInterval: POLL_INTERVALS.FAST, skip: !nodeId }
  )
  const rows = data?.batches || []
  return (
    <DataGrid
      columns={batchColumns}
      rows={rows}
      getRowId={r => r.batchId}
      loading={isFetching}
      height={420}
    />
  )
}
BatchesTab.propTypes = { nodeId: PropTypes.string.isRequired }

function ErrorsTab({ nodeId }) {
  const { data, isFetching } = useGetNodeErrorsQuery(
    { nodeId },
    { pollingInterval: POLL_INTERVALS.FAST, skip: !nodeId }
  )
  const rows = data?.errors || []
  if (!isFetching && rows.length === 0) {
    return (
      <EmptyState
        title="No recorded errors"
        detail="Nothing in the recent error window."
        icon="success"
      />
    )
  }
  return (
    <DataGrid
      columns={errorColumns}
      rows={rows}
      getRowId={r => r.id}
      loading={isFetching}
      height={420}
    />
  )
}
ErrorsTab.propTypes = { nodeId: PropTypes.string.isRequired }

function SchemaTab({ namespace = '', table = '' }) {
  const { data, isFetching } = useGetTableQuery(
    { namespace, table },
    { skip: !namespace || !table }
  )
  if (!namespace || !table) {
    return (
      <EmptyState
        title="No backing table"
        detail="This node does not back an Iceberg table."
      />
    )
  }
  const cols = data?.columns || []
  if (!isFetching && cols.length === 0) {
    return (
      <EmptyState
        title="Schema unavailable"
        detail="Schema not yet available for this table."
      />
    )
  }
  return (
    <Stack gap={0.5} sx={{ py: 0.5 }}>
      <Stack
        direction="row"
        sx={{
          fontSize: 10,
          fontWeight: 700,
          color: 'text.secondary',
          textTransform: 'uppercase',
          pb: 0.5,
          borderBottom: theme => `1px solid ${theme.palette.divider}`,
        }}
      >
        <Box sx={{ flex: 2 }}>Name</Box>
        <Box sx={{ flex: 2 }}>Type</Box>
        <Box sx={{ flex: 0.6 }}>Null?</Box>
      </Stack>
      {cols.map(c => (
        <Stack
          key={c.id ?? c.name}
          direction="row"
          sx={{
            fontSize: 12,
            py: 0.5,
            borderBottom: theme => `1px solid ${theme.palette.divider}`,
          }}
        >
          <Box sx={{ flex: 2, fontWeight: 600 }}>{c.name}</Box>
          <Box
            sx={{
              flex: 2,
              fontFamily: 'Roboto Mono, monospace',
              color: 'primary.main',
            }}
          >
            {c.type}
          </Box>
          <Box sx={{ flex: 0.6, color: 'text.secondary' }}>
            {c.nullable ? 'yes' : 'no'}
          </Box>
        </Stack>
      ))}
    </Stack>
  )
}
SchemaTab.propTypes = { namespace: PropTypes.string, table: PropTypes.string }

function SampleTab({ namespace = '', table = '' }) {
  const { data, isFetching } = useGetTableSampleQuery(
    { namespace, table, limit: 100 },
    { skip: !namespace || !table }
  )
  if (!namespace || !table) {
    return (
      <EmptyState
        title="No backing table"
        detail="This node does not back an Iceberg table."
      />
    )
  }
  const cols = (data?.columns || []).map(name => ({
    field: name,
    headerName: name,
    minWidth: 120,
    flex: 1,
  }))
  const rows = data?.rows || []
  if (!isFetching && rows.length === 0) {
    return (
      <EmptyState title="No rows" detail="The sample query returned no rows." />
    )
  }
  return (
    <DataGrid
      columns={cols}
      rows={rows}
      getRowId={r => r.__id}
      loading={isFetching}
      height={420}
    />
  )
}
SampleTab.propTypes = { namespace: PropTypes.string, table: PropTypes.string }

function SnapshotsTab({ namespace = '', table = '' }) {
  const { data, isFetching } = useGetSnapshotsQuery(
    { namespace, table },
    { skip: !namespace || !table }
  )
  if (!namespace || !table) {
    return (
      <EmptyState
        title="No backing table"
        detail="This node does not back an Iceberg table."
      />
    )
  }
  const rows = data?.snapshots || []
  return (
    <DataGrid
      columns={snapshotColumns}
      rows={rows}
      getRowId={r => r.snapshotId}
      loading={isFetching}
      height={420}
    />
  )
}
SnapshotsTab.propTypes = {
  namespace: PropTypes.string,
  table: PropTypes.string,
}

// ---------------------------------------------------------------------------
// Generic overview (source / custom nodes).
// ---------------------------------------------------------------------------

function OverviewTab({ node }) {
  const data = node?.data || {}
  const rows = [
    ['Type', data.type || data.kind || '—'],
    ['Layer', data.layer || '—'],
    ['Status', data.status || '—'],
    ['Job id', data.jobId || '—'],
    ['Container', data.containerName || '—'],
  ].filter(([, v]) => v && v !== '—')
  return (
    <Stack gap={0.75} sx={{ py: 0.5 }}>
      {rows.length === 0 ? (
        <EmptyState title="No details" />
      ) : (
        rows.map(([k, v]) => (
          <Stack key={k} direction="row" justifyContent="space-between">
            <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>
              {k}
            </Typography>
            <Typography sx={{ fontSize: 12, fontWeight: 600 }}>{v}</Typography>
          </Stack>
        ))
      )}
    </Stack>
  )
}
OverviewTab.propTypes = { node: PropTypes.object }

// ---------------------------------------------------------------------------
// Edit-transform launcher (silver/gold transformer nodes only).
// ---------------------------------------------------------------------------

function EditTransformTab({ node, onClose }) {
  const navigate = useNavigate()
  const data = node?.data || {}
  const namespace = data.namespace || data.layer || ''
  const table = data.table || ''
  const layer = data.layer || namespace
  const targetId = namespace && table ? `${namespace}.${table}` : ''

  const openBuilder = () => {
    if (!targetId) return
    onClose?.()
    navigate(`/transforms/${encodeURIComponent(targetId)}?layer=${layer}`)
  }

  return (
    <Stack gap={1.5} sx={{ py: 1 }}>
      <Typography sx={{ fontSize: 13, color: 'text.secondary' }}>
        This node runs the no-code transform that writes{' '}
        <strong>{targetId || 'its target table'}</strong>. Open the Transform
        Builder to edit its sources, target schema, grain, and merge keys.
      </Typography>
      <Box>
        <Button
          variant="contained"
          size="small"
          startIcon={<Icon name="edit" size={16} />}
          disabled={!targetId}
          onClick={openBuilder}
        >
          Edit transform
        </Button>
      </Box>
      {!targetId ? (
        <Typography sx={{ fontSize: 12, color: 'text.disabled' }}>
          This node has no backing target table to edit.
        </Typography>
      ) : null}
    </Stack>
  )
}
EditTransformTab.propTypes = {
  node: PropTypes.object,
  onClose: PropTypes.func,
}

// ---------------------------------------------------------------------------
// Tab label registry + per-id renderer dispatch.
// ---------------------------------------------------------------------------

const TAB_LABELS = {
  [TAB.LOGS]: 'Logs',
  [TAB.SPARK_UI]: 'Spark UI',
  [TAB.JOB_CONTROL]: 'Job control',
  [TAB.SETTINGS]: 'Settings',
  [TAB.EDIT_TRANSFORM]: 'Edit transform',
  [TAB.SCHEMA]: 'Schema',
  [TAB.SAMPLE]: 'Sample rows',
  [TAB.SNAPSHOTS]: 'Snapshots',
  [TAB.BATCHES]: 'Recent batches',
  [TAB.KAFKA_CONFIG]: 'Config',
  [TAB.KAFKA_LAG]: 'Consumer lag',
  [TAB.KAFKA_PEEK]: 'Peek messages',
  [TAB.TRINO_QUERIES]: 'Recent queries',
  [TAB.TRINO_CONN]: 'Connection info',
  [TAB.ERRORS]: 'Errors',
  [TAB.OVERVIEW]: 'Overview',
}

export default function PipelineDrilldownDrawer({
  open,
  onClose,
  node = null,
  editable = false,
  onSaveNodeSettings = undefined,
  onRenameNode = undefined,
}) {
  const namespace = node?.data?.namespace || ''
  const table = node?.data?.table || ''
  const topic = node?.data?.topic || ''
  const nodeId = node?.id || ''
  const config = configForNode(node)

  // Map a tab id → its panel ELEMENT. `Tabbed` mounts only the active tab's
  // element, so inactive panels' hooks (log/lag polling) never run. Returning
  // elements (not component fns) keeps eslint's display-name rule happy.
  const panelForTab = id => {
    switch (id) {
      case TAB.LOGS:
        return <LogsTab nodeId={nodeId} open={open} />
      case TAB.SPARK_UI:
        return <SparkUiTab node={node} />
      case TAB.JOB_CONTROL:
        return <JobControlTab node={node} />
      case TAB.EDIT_TRANSFORM:
        return <EditTransformTab node={node} onClose={onClose} />
      case TAB.SETTINGS:
        return (
          <NodeSettingsPanel
            node={node}
            editable={editable}
            onSave={onSaveNodeSettings}
            onRename={onRenameNode}
          />
        )
      case TAB.SCHEMA:
        return <SchemaTab namespace={namespace} table={table} />
      case TAB.SAMPLE:
        return <SampleTab namespace={namespace} table={table} />
      case TAB.SNAPSHOTS:
        return <SnapshotsTab namespace={namespace} table={table} />
      case TAB.BATCHES:
        return nodeId ? (
          <BatchesTab nodeId={nodeId} />
        ) : (
          <EmptyState title="Select a node" />
        )
      case TAB.KAFKA_CONFIG:
        return <KafkaConfigTab topic={topic} />
      case TAB.KAFKA_LAG:
        return <KafkaLagTab topic={topic} open={open} />
      case TAB.KAFKA_PEEK:
        return <KafkaPeekTab topic={topic} />
      case TAB.TRINO_QUERIES:
        return <TrinoQueriesTab />
      case TAB.TRINO_CONN:
        return <TrinoConnectionTab node={node} />
      case TAB.ERRORS:
        return nodeId ? (
          <ErrorsTab nodeId={nodeId} />
        ) : (
          <EmptyState title="Select a node" />
        )
      case TAB.OVERVIEW:
      default:
        return <OverviewTab node={node} />
    }
  }

  const tabs = (config.drilldownTabs || [TAB.OVERVIEW]).map(id => ({
    value: id,
    label: TAB_LABELS[id] || id,
    render: panelForTab(id),
  }))

  const title = node ? (
    <Stack direction="row" alignItems="center" gap={1}>
      <Icon name={config.icon || 'circle'} size={18} />
      <Typography sx={{ fontWeight: 700, fontSize: 14 }}>
        {node?.data?.label || node?.id}
      </Typography>
      <Typography
        sx={{
          fontSize: 9.5,
          fontWeight: 700,
          letterSpacing: '0.04em',
          textTransform: 'uppercase',
          color: 'text.secondary',
          border: t => `1px solid ${t.palette.divider}`,
          borderRadius: 0.75,
          px: 0.5,
          lineHeight: 1.7,
        }}
      >
        {config.label}
      </Typography>
      <StatusPill status={node?.data?.status} size="small" />
    </Stack>
  ) : (
    'Pipeline node'
  )

  return (
    <SideDrawer open={open} onClose={onClose} width={760} title={title}>
      {/* key forces tab state to reset when switching nodes */}
      <Tabbed key={nodeId} tabs={tabs} defaultValue={tabs[0]?.value} />
    </SideDrawer>
  )
}

PipelineDrilldownDrawer.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  node: PropTypes.shape({ id: PropTypes.string, data: PropTypes.object }),
  editable: PropTypes.bool,
  onSaveNodeSettings: PropTypes.func,
  onRenameNode: PropTypes.func,
}
