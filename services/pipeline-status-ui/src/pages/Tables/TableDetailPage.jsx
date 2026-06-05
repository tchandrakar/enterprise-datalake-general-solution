import { useMemo, useState } from 'react'
import { useNavigate, useParams } from 'react-router-dom'
import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import Divider from '@mui/material/Divider'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import Stack from '@mui/material/Stack'
import Tab from '@mui/material/Tab'
import Tabs from '@mui/material/Tabs'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'

import ArrowBackIcon from '@mui/icons-material/ArrowBack'
import GridOnOutlinedIcon from '@mui/icons-material/GridOnOutlined'
import InsertDriveFileOutlinedIcon from '@mui/icons-material/InsertDriveFileOutlined'
import PlayArrowOutlinedIcon from '@mui/icons-material/PlayArrowOutlined'
import RefreshOutlinedIcon from '@mui/icons-material/RefreshOutlined'
import ScheduleOutlinedIcon from '@mui/icons-material/ScheduleOutlined'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'

import {
  DataTable,
  Empty,
  Loading,
  PageHeader,
  SectionCard,
  StatCard,
} from '../../components/mui'
import {
  useGetSnapshotsQuery,
  useGetTableQuery,
  useGetTableSampleQuery,
} from '../../redux/services/pipelineApi'
import {
  formatBytes,
  formatNumber,
  formatRelativeTime,
  shortenId,
} from '../../utils/formatters'
import usePageTitle from '../../hooks/usePageTitle'

function snapshotColumns(theme) {
  return [
    {
      field: 'snapshotId',
      headerName: 'Snapshot',
      minWidth: 150,
      flex: 0.7,
      renderCell: ({ value }) => (
        <Tooltip title={String(value ?? '')}>
          <Chip
            label={shortenId(value)}
            size="small"
            sx={{
              height: 22,
              fontSize: 11,
              fontFamily: 'Roboto Mono, monospace',
              fontWeight: 600,
              color: theme.palette.primary.main,
              backgroundColor: alpha(theme.palette.primary.main, 0.12),
            }}
          />
        </Tooltip>
      ),
    },
    {
      field: 'parentId',
      headerName: 'Parent',
      minWidth: 120,
      flex: 0.5,
      valueFormatter: v => shortenId(v),
    },
    {
      field: 'operation',
      headerName: 'Op',
      minWidth: 100,
      flex: 0.4,
      renderCell: ({ value }) =>
        value ? (
          <Chip
            label={value}
            size="small"
            variant="outlined"
            sx={{ height: 20, fontSize: 10.5 }}
          />
        ) : (
          '—'
        ),
    },
    {
      field: 'addedRecords',
      headerName: 'Rows added',
      minWidth: 120,
      flex: 0.5,
      type: 'number',
      align: 'left',
      headerAlign: 'left',
      valueFormatter: v => formatNumber(v),
    },
    {
      field: 'totalRecords',
      headerName: 'Total rows',
      minWidth: 120,
      flex: 0.5,
      type: 'number',
      align: 'left',
      headerAlign: 'left',
      valueFormatter: v => formatNumber(v),
    },
    {
      field: 'committedAt',
      headerName: 'Committed',
      minWidth: 130,
      flex: 0.6,
      valueFormatter: v => formatRelativeTime(v),
    },
  ]
}

function SchemaTable({ columns, loading }) {
  const theme = useTheme()
  if (loading) return <Loading variant="skeleton" rows={6} />
  if (!columns.length) {
    return (
      <Empty
        title="Schema unavailable"
        detail="Could not load the table schema."
      />
    )
  }
  const headerSx = {
    fontSize: 10.5,
    fontWeight: 700,
    letterSpacing: '0.05em',
    color: 'text.secondary',
    textTransform: 'uppercase',
  }
  return (
    <Box>
      <Stack
        direction="row"
        sx={{ px: 1, pb: 1, borderBottom: `1px solid ${theme.palette.divider}` }}
      >
        <Box sx={{ flex: 2, ...headerSx }}>Name</Box>
        <Box sx={{ flex: 2, ...headerSx }}>Type</Box>
        <Box sx={{ flex: 0.6, ...headerSx }}>Null?</Box>
        <Box sx={{ flex: 4, ...headerSx }}>Doc</Box>
      </Stack>
      {columns.map(c => (
        <Stack
          key={c.id ?? c.name}
          direction="row"
          alignItems="center"
          sx={{
            px: 1,
            py: 0.75,
            fontSize: 12.5,
            borderBottom: `1px solid ${theme.palette.divider}`,
            '&:hover': {
              backgroundColor: alpha(theme.palette.primary.main, 0.04),
            },
          }}
        >
          <Box sx={{ flex: 2, fontWeight: 600 }}>{c.name}</Box>
          <Box
            sx={{
              flex: 2,
              fontFamily: 'Roboto Mono, monospace',
              color: 'primary.main',
              fontSize: 12,
            }}
          >
            {c.type}
          </Box>
          <Box sx={{ flex: 0.6 }}>
            <Chip
              label={c.nullable ? 'yes' : 'no'}
              size="small"
              variant="outlined"
              color={c.nullable ? 'default' : 'warning'}
              sx={{ height: 18, fontSize: 10 }}
            />
          </Box>
          <Box sx={{ flex: 4, color: 'text.secondary' }}>{c.doc || '—'}</Box>
        </Stack>
      ))}
    </Box>
  )
}

SchemaTable.propTypes = {
  columns: PropTypes.arrayOf(PropTypes.object).isRequired,
  loading: PropTypes.bool,
}

export default function TableDetailPage() {
  const { namespace, table } = useParams()
  const theme = useTheme()
  const navigate = useNavigate()
  const [tab, setTab] = useState('schema')
  usePageTitle(`${namespace}.${table}`)

  const {
    data: tableData,
    isFetching: tableLoading,
    refetch: refetchTable,
  } = useGetTableQuery({ namespace, table })
  const { data: sampleData, isFetching: sampleLoading } =
    useGetTableSampleQuery({ namespace, table, limit: 100 })
  const { data: snapshotData, isFetching: snapsLoading } = useGetSnapshotsQuery(
    { namespace, table }
  )

  const schemaCols = tableData?.columns || []
  const sampleRows = sampleData?.rows || []
  const sampleColumns = useMemo(
    () =>
      (sampleData?.columns || []).map(c => ({
        field: c,
        headerName: c,
        minWidth: 140,
        flex: 1,
      })),
    [sampleData]
  )
  const snapshotRows = snapshotData?.snapshots || []
  const partitionFields = tableData?.partitionFields || []
  const snapCols = useMemo(() => snapshotColumns(theme), [theme])

  return (
    <>
      <PageHeader
        title={
          <Stack
            direction="row"
            alignItems="baseline"
            gap={0.5}
            flexWrap="wrap"
          >
            <Typography
              component="span"
              variant="h5"
              sx={{ color: 'text.secondary', fontWeight: 500 }}
            >
              {namespace}.
            </Typography>
            <Typography component="span" variant="h5">
              {table}
            </Typography>
          </Stack>
        }
        subtitle={
          tableLoading
            ? 'Loading table metadata…'
            : tableData?.location || 's3a://warehouse/'
        }
        actions={
          <>
            <Tooltip title="Refresh">
              <IconButton
                size="small"
                onClick={() => refetchTable()}
                aria-label="refresh table"
              >
                <RefreshOutlinedIcon fontSize="small" />
              </IconButton>
            </Tooltip>
            <Button
              variant="outlined"
              size="small"
              startIcon={<ArrowBackIcon sx={{ fontSize: 16 }} />}
              onClick={() => navigate('/tables')}
            >
              Back
            </Button>
            <Button
              variant="contained"
              size="small"
              startIcon={<PlayArrowOutlinedIcon sx={{ fontSize: 16 }} />}
              onClick={() =>
                navigate(
                  `/query?ns=${encodeURIComponent(namespace)}&t=${encodeURIComponent(table)}`
                )
              }
            >
              Query
            </Button>
          </>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        <Grid container spacing={2} sx={{ mb: 2 }}>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Rows"
              value={formatNumber(tableData?.rowCount)}
              icon={<StorageOutlinedIcon />}
              color="primary"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="On disk"
              value={formatBytes(tableData?.sizeBytes)}
              icon={<GridOnOutlinedIcon />}
              color="success"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Data files"
              value={formatNumber(tableData?.fileCount)}
              icon={<InsertDriveFileOutlinedIcon />}
              color="secondary"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Last snapshot"
              value={formatRelativeTime(tableData?.lastUpdated)}
              sub={tableData?.format || 'iceberg'}
              icon={<ScheduleOutlinedIcon />}
              color="info"
            />
          </Grid>
        </Grid>

        {/* Properties — mode + current snapshot + partition spec. */}
        <SectionCard title="Properties" sx={{ mb: 2 }}>
          <Stack direction="row" gap={1} flexWrap="wrap" alignItems="center">
            <Chip
              label={`Mode · ${tableData?.format || 'iceberg'}`}
              size="small"
              variant="outlined"
            />
            <Chip
              label={`Snapshot · ${shortenId(tableData?.snapshotId)}`}
              size="small"
              variant="outlined"
              sx={{ fontFamily: 'Roboto Mono, monospace' }}
            />
            <Divider orientation="vertical" flexItem sx={{ mx: 0.5 }} />
            <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
              Partitioned by:
            </Typography>
            {partitionFields.length ? (
              partitionFields.map(f => (
                <Chip
                  key={typeof f === 'string' ? f : f.name}
                  label={typeof f === 'string' ? f : f.name}
                  size="small"
                  sx={{
                    height: 22,
                    fontSize: 11,
                    color: theme.palette.info.main,
                    backgroundColor: alpha(theme.palette.info.main, 0.12),
                  }}
                />
              ))
            ) : (
              <Typography sx={{ fontSize: 11.5, color: 'text.disabled' }}>
                unpartitioned
              </Typography>
            )}
          </Stack>
        </SectionCard>

        <SectionCard noPadding>
          <Box sx={{ borderBottom: `1px solid ${theme.palette.divider}` }}>
            <Tabs
              value={tab}
              onChange={(_e, v) => setTab(v)}
              sx={{ px: 1, minHeight: 44 }}
            >
              <Tab
                value="schema"
                label={`Schema${schemaCols.length ? ` · ${schemaCols.length}` : ''}`}
                sx={{ minHeight: 44, textTransform: 'none' }}
              />
              <Tab
                value="sample"
                label="Sample"
                sx={{ minHeight: 44, textTransform: 'none' }}
              />
              <Tab
                value="snapshots"
                label={`Snapshots${snapshotRows.length ? ` · ${snapshotRows.length}` : ''}`}
                sx={{ minHeight: 44, textTransform: 'none' }}
              />
            </Tabs>
          </Box>

          <Box sx={{ p: tab === 'schema' ? 2 : 0 }}>
            {tab === 'schema' ? (
              <SchemaTable columns={schemaCols} loading={tableLoading} />
            ) : null}

            {tab === 'sample' ? (
              <DataTable
                columns={sampleColumns}
                rows={sampleRows}
                getRowId={r => r.__id}
                loading={sampleLoading}
                height={520}
                emptyTitle="No sample rows"
                emptyDetail="This table returned no rows to preview."
              />
            ) : null}

            {tab === 'snapshots' ? (
              <DataTable
                columns={snapCols}
                rows={snapshotRows}
                getRowId={r => r.snapshotId}
                loading={snapsLoading}
                height={520}
                emptyTitle="No snapshots"
                emptyDetail="No snapshot history is available for this table yet."
              />
            ) : null}
          </Box>
        </SectionCard>
      </Box>
    </>
  )
}
