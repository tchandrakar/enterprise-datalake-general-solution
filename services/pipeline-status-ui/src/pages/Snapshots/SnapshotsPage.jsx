import { useMemo, useState } from 'react'

import Autocomplete from '@mui/material/Autocomplete'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Grid from '@mui/material/Grid'
import Stack from '@mui/material/Stack'
import TextField from '@mui/material/TextField'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'
import HistoryIcon from '@mui/icons-material/History'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'
import AddCircleOutlineIcon from '@mui/icons-material/AddCircleOutline'
import AccessTimeIcon from '@mui/icons-material/AccessTime'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'

import {
  DataTable,
  Empty,
  Loading,
  PageHeader,
  SectionCard,
  StatCard,
  StatusChip,
} from '../../components/mui'
import {
  useExecuteQueryMutation,
  useGetSnapshotsQuery,
  useGetTablesQuery,
} from '../../redux/services/pipelineApi'
import {
  formatNumber,
  formatRelativeTime,
  shortenId,
} from '../../utils/formatters'
import usePageTitle from '../../hooks/usePageTitle'

// Iceberg snapshot operations -> StatusChip status vocabulary, so the operation
// pill tints from the same theme.palette.status tokens the DAG uses.
const OPERATION_STATUS = {
  append: 'ok',
  overwrite: 'running',
  delete: 'failed',
  replace: 'paused',
}

/** Absolute local timestamp for the snapshot commit (tooltip + readable cell). */
function formatTimestamp(input) {
  if (!input) return '—'
  const t = typeof input === 'number' ? input : Date.parse(input)
  if (Number.isNaN(t)) return '—'
  return new Date(t).toLocaleString()
}

/**
 * SnapshotsPage — per-table Iceberg snapshot timeline. Pick (namespace, table),
 * see every commit (snapshotId, operation, committedAt, added/total rows) in a
 * sortable grid plus a roll-up of KPIs. Selecting a snapshot and pressing
 * "Sample at snapshot" issues a SELECT … FOR VERSION AS OF (time-travel) via
 * executeQuery with asOfSnapshotId; the rows-as-of render inline below.
 */
export default function SnapshotsPage() {
  usePageTitle('Snapshots')
  const theme = useTheme()

  const [selectedTable, setSelectedTable] = useState(null)
  const [selectedSnapshotId, setSelectedSnapshotId] = useState(null)

  const { data: tablesData, isFetching: tablesLoading } = useGetTablesQuery({})
  const tableOptions = useMemo(
    () =>
      (tablesData?.tables || []).map(t => ({
        label: `${t.namespace}.${t.name}`,
        namespace: t.namespace,
        name: t.name,
      })),
    [tablesData]
  )

  const {
    data: snapsData,
    isFetching: snapsLoading,
    isError: snapsError,
  } = useGetSnapshotsQuery(
    selectedTable
      ? { namespace: selectedTable.namespace, table: selectedTable.name }
      : { namespace: '', table: '' },
    { skip: !selectedTable }
  )
  const snaps = useMemo(() => snapsData?.snapshots || [], [snapsData])

  const selectedSnapshot = useMemo(
    () => snaps.find(s => s.snapshotId === selectedSnapshotId) || null,
    [snaps, selectedSnapshotId]
  )

  // Roll-up KPIs for the picked table's snapshot history. The list arrives
  // newest-first; the latest commit is the current head.
  const stats = useMemo(() => {
    if (snaps.length === 0) return null
    const latest = snaps[0]
    const totalAdded = snaps.reduce((sum, s) => sum + (s.addedRecords || 0), 0)
    return {
      count: snaps.length,
      latest,
      latestRows: latest?.totalRecords,
      totalAdded,
    }
  }, [snaps])

  const [executeQuery, { data: queryData, isLoading: querying }] =
    useExecuteQueryMutation()

  const onSample = async () => {
    if (!selectedTable || !selectedSnapshot) return
    const sql = `SELECT *
FROM lakehouse.${selectedTable.namespace}.${selectedTable.name}
FOR VERSION AS OF ${selectedSnapshot.snapshotId}
LIMIT 100`
    try {
      await executeQuery({
        sql,
        limit: 100,
        asOfSnapshotId: selectedSnapshot.snapshotId,
      }).unwrap()
    } catch {
      // toast handled by the axios interceptor
    }
  }

  const snapshotColumns = useMemo(
    () => [
      {
        field: 'snapshotId',
        headerName: 'Snapshot',
        minWidth: 160,
        flex: 0.8,
        renderCell: ({ value }) => (
          <Tooltip title={String(value)} placement="top">
            <Box
              component="span"
              sx={{
                fontFamily: 'Roboto Mono, monospace',
                fontWeight: 600,
                color: 'primary.main',
              }}
            >
              {shortenId(value)}
            </Box>
          </Tooltip>
        ),
      },
      {
        field: 'operation',
        headerName: 'Operation',
        minWidth: 130,
        flex: 0.55,
        renderCell: ({ value }) =>
          value ? (
            <StatusChip
              status={OPERATION_STATUS[String(value).toLowerCase()] || 'unknown'}
              label={value}
              showIcon={false}
            />
          ) : (
            <span>—</span>
          ),
      },
      {
        field: 'parentId',
        headerName: 'Parent',
        minWidth: 120,
        flex: 0.5,
        renderCell: ({ value }) => (
          <Box
            component="span"
            sx={{
              fontFamily: 'Roboto Mono, monospace',
              color: 'text.secondary',
            }}
          >
            {shortenId(value)}
          </Box>
        ),
      },
      {
        field: 'addedRecords',
        headerName: 'Rows added',
        type: 'number',
        minWidth: 120,
        flex: 0.5,
        valueFormatter: v => formatNumber(v),
      },
      {
        field: 'totalRecords',
        headerName: 'Total rows',
        type: 'number',
        minWidth: 120,
        flex: 0.5,
        valueFormatter: v => formatNumber(v),
      },
      {
        field: 'committedAt',
        headerName: 'Committed',
        minWidth: 150,
        flex: 0.7,
        renderCell: ({ value }) => (
          <Tooltip title={formatTimestamp(value)} placement="top">
            <span>{formatRelativeTime(value)}</span>
          </Tooltip>
        ),
      },
    ],
    []
  )

  const sampleColumns = (queryData?.columns || []).map(c => ({
    field: c,
    headerName: c,
    minWidth: 140,
    flex: 1,
  }))
  const sampleRows = queryData?.rows || []

  const canSample = Boolean(selectedTable && selectedSnapshot) && !querying

  return (
    <>
      <PageHeader
        title="Snapshots & time-travel"
        subtitle="Browse the Iceberg commit history of a table, then sample its rows exactly as they were at any snapshot."
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        {/* Picker bar -------------------------------------------------------- */}
        <SectionCard sx={{ mb: 2.5 }}>
          <Stack
            direction={{ xs: 'column', md: 'row' }}
            gap={2}
            alignItems={{ xs: 'stretch', md: 'center' }}
            flexWrap="wrap"
          >
            <Autocomplete
              size="small"
              options={tableOptions}
              loading={tablesLoading}
              value={selectedTable}
              onChange={(_e, val) => {
                setSelectedTable(val)
                setSelectedSnapshotId(null)
              }}
              sx={{ width: { xs: '100%', md: 320 } }}
              renderInput={p => (
                <TextField {...p} label="Table" placeholder="namespace.table" />
              )}
              getOptionLabel={o => o?.label || ''}
              isOptionEqualToValue={(a, b) => a.label === b.label}
            />

            <Autocomplete
              size="small"
              options={snaps}
              value={selectedSnapshot}
              disabled={!selectedTable || snaps.length === 0}
              onChange={(_e, val) =>
                setSelectedSnapshotId(val ? val.snapshotId : null)
              }
              sx={{ width: { xs: '100%', md: 360 } }}
              renderInput={p => (
                <TextField {...p} label="Snapshot (for time-travel)" />
              )}
              getOptionLabel={o =>
                o?.snapshotId
                  ? `${shortenId(o.snapshotId)} · ${o.operation || 'snapshot'}`
                  : ''
              }
              isOptionEqualToValue={(a, b) => a.snapshotId === b.snapshotId}
            />

            <Button
              variant="contained"
              size="medium"
              startIcon={<PlayArrowIcon />}
              onClick={onSample}
              disabled={!canSample}
              sx={{ flexShrink: 0 }}
            >
              Sample at snapshot
            </Button>
          </Stack>
        </SectionCard>

        {/* KPI roll-up ------------------------------------------------------- */}
        {stats ? (
          <Grid container spacing={2} sx={{ mb: 2.5 }}>
            <Grid item xs={12} sm={6} md={3}>
              <StatCard
                label="Snapshots"
                value={formatNumber(stats.count)}
                sub="commits in history"
                icon={<HistoryIcon fontSize="inherit" />}
                color="primary"
              />
            </Grid>
            <Grid item xs={12} sm={6} md={3}>
              <StatCard
                label="Current rows"
                value={formatNumber(stats.latestRows)}
                sub="at latest snapshot"
                icon={<StorageOutlinedIcon fontSize="inherit" />}
                color="info"
              />
            </Grid>
            <Grid item xs={12} sm={6} md={3}>
              <StatCard
                label="Rows added"
                value={formatNumber(stats.totalAdded)}
                sub="across all commits"
                icon={<AddCircleOutlineIcon fontSize="inherit" />}
                color="success"
              />
            </Grid>
            <Grid item xs={12} sm={6} md={3}>
              <StatCard
                label="Last commit"
                value={formatRelativeTime(stats.latest?.committedAt)}
                sub={stats.latest?.operation || '—'}
                icon={<AccessTimeIcon fontSize="inherit" />}
                color="warning"
              />
            </Grid>
          </Grid>
        ) : null}

        {/* Snapshot timeline ------------------------------------------------- */}
        <SectionCard
          title="Snapshot history"
          subheader={
            selectedTable
              ? selectedTable.label
              : 'Pick a table to load its commit timeline'
          }
          icon={<HistoryIcon fontSize="inherit" />}
          noPadding
          sx={{ mb: queryData || querying ? 2.5 : 0 }}
        >
          {!selectedTable ? (
            <Empty
              title="No table selected"
              detail="Choose a table above to browse its Iceberg snapshot history."
              icon={<StorageOutlinedIcon fontSize="inherit" />}
            />
          ) : snapsError ? (
            <Empty
              title="Could not load snapshots"
              detail="The control-plane API did not return a snapshot history for this table."
            />
          ) : (
            <DataTable
              columns={snapshotColumns}
              rows={snaps}
              getRowId={r => r.snapshotId}
              loading={snapsLoading}
              height={420}
              onRowClick={params => setSelectedSnapshotId(params.id)}
              emptyTitle="No snapshots"
              emptyDetail="This table has no committed snapshots yet."
              getRowClassName={params =>
                params.id === selectedSnapshotId ? 'row-selected' : ''
              }
              sx={{
                '& .row-selected': {
                  backgroundColor: alpha(theme.palette.primary.main, 0.12),
                },
              }}
            />
          )}
        </SectionCard>

        {/* Time-travel sample ------------------------------------------------ */}
        {querying && !queryData ? (
          <SectionCard
            title="Sampling at snapshot…"
            icon={<PlayArrowIcon fontSize="inherit" />}
          >
            <Loading label="Running time-travel query" height={160} />
          </SectionCard>
        ) : queryData ? (
          <SectionCard
            title={`Rows as of ${shortenId(selectedSnapshot?.snapshotId)}`}
            subheader={
              <Typography
                component="span"
                variant="body2"
                color="text.secondary"
              >
                {formatNumber(sampleRows.length)} rows ·{' '}
                {queryData?.durationMs ?? '?'} ms
                {selectedSnapshot?.operation
                  ? ` · ${selectedSnapshot.operation}`
                  : ''}
              </Typography>
            }
            icon={<PlayArrowIcon fontSize="inherit" />}
            noPadding
          >
            <DataTable
              columns={sampleColumns}
              rows={sampleRows}
              getRowId={r => r.__id}
              loading={querying}
              height={460}
              emptyTitle="No rows at this snapshot"
            />
          </SectionCard>
        ) : null}
      </Box>
    </>
  )
}
