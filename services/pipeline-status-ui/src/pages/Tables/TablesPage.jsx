import { useMemo, useState } from 'react'
import { useNavigate } from 'react-router-dom'

import Box from '@mui/material/Box'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import InputAdornment from '@mui/material/InputAdornment'
import Stack from '@mui/material/Stack'
import TextField from '@mui/material/TextField'
import ToggleButton from '@mui/material/ToggleButton'
import ToggleButtonGroup from '@mui/material/ToggleButtonGroup'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import IconButton from '@mui/material/IconButton'
import { alpha, useTheme } from '@mui/material/styles'

import GridOnOutlinedIcon from '@mui/icons-material/GridOnOutlined'
import InsertDriveFileOutlinedIcon from '@mui/icons-material/InsertDriveFileOutlined'
import LayersOutlinedIcon from '@mui/icons-material/LayersOutlined'
import RefreshOutlinedIcon from '@mui/icons-material/RefreshOutlined'
import SearchOutlinedIcon from '@mui/icons-material/SearchOutlined'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'
import TableViewOutlinedIcon from '@mui/icons-material/TableViewOutlined'

import {
  DataTable,
  ErrorState,
  PageHeader,
  SectionCard,
  StatCard,
} from '../../components/mui'
import { useGetTablesQuery } from '../../redux/services/pipelineApi'
import {
  formatBytes,
  formatNumber,
  formatRelativeTime,
} from '../../utils/formatters'
import usePageTitle from '../../hooks/usePageTitle'

const LAYERS = ['all', 'bronze', 'silver', 'gold']

// Each Iceberg namespace maps to a lakehouse layer; tint the namespace chip so
// the catalog reads at a glance (bronze/silver/gold).
const LAYER_COLOR = {
  bronze: '#B87333',
  silver: '#9AA4B2',
  gold: '#E0A800',
}

function layerOf(namespace) {
  const n = (namespace || '').toLowerCase()
  if (n.includes('bronze')) return 'bronze'
  if (n.includes('silver')) return 'silver'
  if (n.includes('gold')) return 'gold'
  return null
}

function buildColumns(theme) {
  return [
    {
      field: 'namespace',
      headerName: 'Namespace',
      minWidth: 120,
      flex: 0.5,
      renderCell: ({ value }) => {
        const layer = layerOf(value)
        const color = LAYER_COLOR[layer] || theme.palette.text.secondary
        return (
          <Chip
            label={value}
            size="small"
            sx={{
              height: 22,
              fontSize: 11,
              fontWeight: 600,
              color,
              backgroundColor: alpha(color, 0.14),
            }}
          />
        )
      },
    },
    {
      field: 'name',
      headerName: 'Table',
      minWidth: 220,
      flex: 1.4,
      renderCell: ({ value }) => (
        <Stack direction="row" alignItems="center" gap={1}>
          <TableViewOutlinedIcon sx={{ fontSize: 16, color: 'text.disabled' }} />
          <Typography sx={{ fontSize: 12.5, fontWeight: 600 }}>{value}</Typography>
        </Stack>
      ),
    },
    {
      field: 'format',
      headerName: 'Mode',
      minWidth: 100,
      flex: 0.5,
      renderCell: ({ value }) =>
        value ? (
          <Chip
            label={value}
            size="small"
            variant="outlined"
            sx={{ height: 22, fontSize: 11 }}
          />
        ) : (
          <Box component="span" sx={{ color: 'text.disabled' }}>
            —
          </Box>
        ),
    },
    {
      field: 'rowCount',
      headerName: 'Rows',
      minWidth: 120,
      flex: 0.6,
      type: 'number',
      align: 'left',
      headerAlign: 'left',
      valueFormatter: v => formatNumber(v),
    },
    {
      field: 'sizeBytes',
      headerName: 'Size',
      minWidth: 110,
      flex: 0.5,
      type: 'number',
      align: 'left',
      headerAlign: 'left',
      valueFormatter: v => formatBytes(v),
    },
    {
      field: 'fileCount',
      headerName: 'Files',
      minWidth: 90,
      flex: 0.4,
      type: 'number',
      align: 'left',
      headerAlign: 'left',
      valueFormatter: v => formatNumber(v),
    },
    {
      field: 'lastUpdated',
      headerName: 'Last snapshot',
      minWidth: 140,
      flex: 0.7,
      valueFormatter: v => formatRelativeTime(v),
    },
  ]
}

export default function TablesPage() {
  usePageTitle('Tables')
  const theme = useTheme()
  const navigate = useNavigate()
  const [layer, setLayer] = useState('all')
  const [search, setSearch] = useState('')

  const { data, isFetching, isError, refetch } = useGetTablesQuery(
    layer === 'all' ? {} : { layer }
  )

  const allTables = useMemo(() => data?.tables || [], [data])

  const rows = useMemo(() => {
    const q = search.trim().toLowerCase()
    return allTables
      .filter(t =>
        q ? `${t.namespace}.${t.name}`.toLowerCase().includes(q) : true
      )
      .map(t => ({ id: `${t.namespace}.${t.name}`, ...t }))
  }, [allTables, search])

  // Catalog rollups for the KPI tiles (respect the active layer filter).
  const stats = useMemo(() => {
    const totalRows = allTables.reduce((a, t) => a + (t.rowCount || 0), 0)
    const totalFiles = allTables.reduce((a, t) => a + (t.fileCount || 0), 0)
    const totalBytes = allTables.reduce((a, t) => a + (t.sizeBytes || 0), 0)
    return {
      tableCount: allTables.length,
      totalRows,
      totalFiles,
      totalBytes,
    }
  }, [allTables])

  const columns = useMemo(() => buildColumns(theme), [theme])

  return (
    <>
      <PageHeader
        title="Iceberg tables"
        subtitle="Catalog lakehouse · warehouse s3a://warehouse/. Click a row to open schema, sample rows, and snapshot history."
        actions={
          <>
            <ToggleButtonGroup
              value={layer}
              exclusive
              size="small"
              onChange={(_e, val) => val && setLayer(val)}
            >
              {LAYERS.map(n => (
                <ToggleButton
                  key={n}
                  value={n}
                  sx={{ textTransform: 'capitalize', px: 2 }}
                >
                  {n}
                </ToggleButton>
              ))}
            </ToggleButtonGroup>
            <Tooltip title="Refresh catalog">
              <IconButton
                size="small"
                onClick={() => refetch()}
                aria-label="refresh tables"
              >
                <RefreshOutlinedIcon fontSize="small" />
              </IconButton>
            </Tooltip>
          </>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        {isError ? (
          <Box sx={{ mb: 2 }}>
            <SectionCard>
              <ErrorState detail="Could not reach the catalog. The table list recovers automatically when the control-plane API is back." />
            </SectionCard>
          </Box>
        ) : null}

        <Grid container spacing={2} sx={{ mb: 2 }}>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Tables"
              value={formatNumber(stats.tableCount)}
              sub={layer === 'all' ? 'all layers' : layer}
              icon={<TableViewOutlinedIcon />}
              color="primary"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Total rows"
              value={formatNumber(stats.totalRows)}
              icon={<StorageOutlinedIcon />}
              color="info"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Data files"
              value={formatNumber(stats.totalFiles)}
              icon={<InsertDriveFileOutlinedIcon />}
              color="secondary"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="On disk"
              value={formatBytes(stats.totalBytes)}
              icon={<GridOnOutlinedIcon />}
              color="success"
            />
          </Grid>
        </Grid>

        <SectionCard
          noPadding
          title="Catalog"
          icon={<LayersOutlinedIcon fontSize="small" />}
          subheader={`${rows.length} of ${stats.tableCount} table${
            stats.tableCount === 1 ? '' : 's'
          }`}
          actions={
            <TextField
              size="small"
              placeholder="Filter tables…"
              value={search}
              onChange={e => setSearch(e.target.value)}
              sx={{ width: { xs: 150, sm: 240 } }}
              InputProps={{
                startAdornment: (
                  <InputAdornment position="start">
                    <SearchOutlinedIcon fontSize="small" />
                  </InputAdornment>
                ),
              }}
            />
          }
        >
          <DataTable
            columns={columns}
            rows={rows}
            loading={isFetching}
            height={600}
            onRowClick={params =>
              navigate(`/tables/${params.row.namespace}/${params.row.name}`)
            }
            emptyTitle={search ? 'No matching tables' : 'No tables found'}
            emptyDetail={
              search
                ? 'No tables match your filter in this layer.'
                : 'The catalog returned no tables for this layer.'
            }
          />
        </SectionCard>
      </Box>
    </>
  )
}
