// TransformsPage — the no-code Transform Builder catalog, rebuilt on plain @mui
// + the shared `src/components/mui` page components. Lists every
// TransformDefinition (id, layer, target, write mode, enabled toggle) and links
// each row to the URL-routed editor at /transforms/:id. "New transform" asks
// silver|gold, then navigates to /transforms/new?layer=<layer>. The enabled
// toggle flips `enabled` in place via PUT (deploy/undeploy) without opening the
// editor.
//
// Data + behaviour are unchanged from the original; only the presentation moved
// from the legacy design-adapter to @mui + components/mui.

import { useMemo, useState } from 'react'
import PropTypes from 'prop-types'
import { useNavigate } from 'react-router-dom'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import Dialog from '@mui/material/Dialog'
import DialogActions from '@mui/material/DialogActions'
import DialogContent from '@mui/material/DialogContent'
import DialogTitle from '@mui/material/DialogTitle'
import IconButton from '@mui/material/IconButton'
import Stack from '@mui/material/Stack'
import Switch from '@mui/material/Switch'
import ToggleButton from '@mui/material/ToggleButton'
import ToggleButtonGroup from '@mui/material/ToggleButtonGroup'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'

import AddIcon from '@mui/icons-material/Add'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutline'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import TransformOutlinedIcon from '@mui/icons-material/TransformOutlined'

import {
  DataTable,
  ErrorState,
  PageHeader,
  SectionCard,
  StatCard,
} from '../../components/mui'
import { getLayerColor } from '../../components/ui'
import {
  useGetTransformsQuery,
  useSaveTransformMutation,
  useDeleteTransformMutation,
} from '../../redux/services/pipelineApi'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'

const LAYERS = ['all', 'silver', 'gold']

const MONO =
  '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'

/** A small layer pill colored from the shared layer vocabulary (matches the DAG). */
function LayerChip({ layer }) {
  const theme = useTheme()
  const color = getLayerColor(theme, layer) || theme.palette.text.secondary
  return (
    <Chip
      label={layer}
      size="small"
      sx={{
        height: 22,
        fontSize: 11,
        fontWeight: 700,
        textTransform: 'uppercase',
        letterSpacing: '0.04em',
        color,
        backgroundColor: alpha(color, 0.14),
      }}
    />
  )
}
LayerChip.propTypes = {
  layer: PropTypes.string.isRequired,
}

export default function TransformsPage() {
  usePageTitle('Transforms')
  const navigate = useNavigate()
  const [layer, setLayer] = useState('all')
  const [newOpen, setNewOpen] = useState(false)
  const [newLayer, setNewLayer] = useState('silver')

  const { data, isFetching, isError } = useGetTransformsQuery(
    layer === 'all' ? {} : { layer }
  )
  const [saveTransform] = useSaveTransformMutation()
  const [deleteTransform] = useDeleteTransformMutation()

  const rows = useMemo(() => data?.transforms || [], [data])

  const counts = useMemo(() => {
    const total = rows.length
    const enabled = rows.filter(r => r.enabled).length
    const silver = rows.filter(r => r.layer === 'silver').length
    const gold = rows.filter(r => r.layer === 'gold').length
    return { total, enabled, silver, gold }
  }, [rows])

  const toggleEnabled = async row => {
    try {
      await saveTransform({
        id: row.id,
        definition: { ...row, enabled: !row.enabled },
      }).unwrap()
      showToast({
        type: 'success',
        message: `${row.targetTable} ${row.enabled ? 'disabled' : 'enabled'}.`,
      })
    } catch {
      // baseQuery interceptor already toasts
    }
  }

  const removeRow = async row => {
    try {
      await deleteTransform({ id: row.id }).unwrap()
      showToast({ type: 'success', message: `Deleted ${row.targetTable}.` })
    } catch {
      // interceptor toasted
    }
  }

  const columns = [
    { field: 'id', headerName: 'Id', minWidth: 120, flex: 0.7 },
    {
      field: 'layer',
      headerName: 'Layer',
      minWidth: 100,
      flex: 0.4,
      renderCell: ({ value }) => <LayerChip layer={value} />,
    },
    {
      field: 'targetTable',
      headerName: 'Target table',
      minWidth: 220,
      flex: 1.2,
      renderCell: ({ value }) => (
        <Typography sx={{ fontFamily: MONO, fontSize: 12.5 }}>{value}</Typography>
      ),
    },
    {
      field: 'writeMode',
      headerName: 'Write',
      minWidth: 100,
      flex: 0.4,
      renderCell: ({ value }) => (
        <Chip
          label={value || 'merge'}
          size="small"
          variant="outlined"
          sx={{ height: 22, fontSize: 11, textTransform: 'lowercase' }}
        />
      ),
    },
    {
      field: 'enabled',
      headerName: 'Enabled',
      minWidth: 100,
      flex: 0.4,
      sortable: false,
      renderCell: ({ row }) => (
        <Switch
          size="small"
          checked={!!row.enabled}
          onClick={e => e.stopPropagation()}
          onChange={() => toggleEnabled(row)}
        />
      ),
    },
    {
      field: '__actions',
      headerName: '',
      minWidth: 100,
      flex: 0.3,
      sortable: false,
      renderCell: ({ row }) => (
        <Stack direction="row" gap={0.5}>
          <Tooltip title="Edit">
            <IconButton
              size="small"
              aria-label="edit"
              onClick={e => {
                e.stopPropagation()
                navigate(`/transforms/${encodeURIComponent(row.id)}`)
              }}
            >
              <EditOutlinedIcon sx={{ fontSize: 18 }} />
            </IconButton>
          </Tooltip>
          <Tooltip title="Delete">
            <IconButton
              size="small"
              aria-label="delete"
              color="error"
              onClick={e => {
                e.stopPropagation()
                removeRow(row)
              }}
            >
              <DeleteOutlineIcon sx={{ fontSize: 18 }} />
            </IconButton>
          </Tooltip>
        </Stack>
      ),
    },
  ]

  const startNew = () => {
    setNewOpen(false)
    navigate(`/transforms/new?layer=${newLayer}`)
  }

  return (
    <Box>
      <PageHeader
        title="Transform builder"
        subtitle="No-code Silver/Gold transform definitions. Click a row to edit its sources, schema, grain, and merge keys."
        actions={
          <Stack direction="row" gap={1.5} alignItems="center" flexWrap="wrap">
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
                  sx={{ textTransform: 'none', px: 2 }}
                >
                  {n}
                </ToggleButton>
              ))}
            </ToggleButtonGroup>
            <Button
              variant="contained"
              size="small"
              startIcon={<AddIcon />}
              onClick={() => setNewOpen(true)}
            >
              New transform
            </Button>
          </Stack>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        <Box
          sx={{
            display: 'grid',
            gap: 2,
            gridTemplateColumns: { xs: '1fr 1fr', md: 'repeat(4, 1fr)' },
            mb: 2,
          }}
        >
          <StatCard
            label="Definitions"
            value={counts.total}
            icon={<TransformOutlinedIcon fontSize="inherit" />}
            color="primary"
          />
          <StatCard
            label="Enabled"
            value={counts.enabled}
            sub={`${counts.total - counts.enabled} disabled`}
            color="success"
          />
          <StatCard label="Silver" value={counts.silver} color="info" />
          <StatCard label="Gold" value={counts.gold} color="warning" />
        </Box>

        {isError ? (
          <Box sx={{ mb: 2 }}>
            <ErrorState />
          </Box>
        ) : null}

        <SectionCard
          title="Transform definitions"
          subheader="Each row maps upstream tables to one target table."
          noPadding
        >
          <DataTable
            columns={columns}
            rows={rows}
            getRowId={r => r.id}
            loading={isFetching}
            height={560}
            onRowClick={params =>
              navigate(`/transforms/${encodeURIComponent(params.row.id)}`)
            }
            emptyTitle="No transforms yet"
            emptyDetail="Create a Silver or Gold transform definition to get started."
          />
        </SectionCard>
      </Box>

      <Dialog
        open={newOpen}
        onClose={() => setNewOpen(false)}
        maxWidth="xs"
        fullWidth
      >
        <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
          New transform
        </DialogTitle>
        <DialogContent>
          <Typography sx={{ fontSize: 13, color: 'text.secondary', mb: 1.5 }}>
            Pick the target layer. Silver reads from bronze; gold reads from
            silver.
          </Typography>
          <ToggleButtonGroup
            value={newLayer}
            exclusive
            size="small"
            fullWidth
            onChange={(_e, val) => val && setNewLayer(val)}
          >
            <ToggleButton value="silver" sx={{ textTransform: 'none' }}>
              silver
            </ToggleButton>
            <ToggleButton value="gold" sx={{ textTransform: 'none' }}>
              gold
            </ToggleButton>
          </ToggleButtonGroup>
        </DialogContent>
        <DialogActions>
          <Button size="small" onClick={() => setNewOpen(false)}>
            Cancel
          </Button>
          <Button size="small" variant="contained" onClick={startNew}>
            Create
          </Button>
        </DialogActions>
      </Dialog>
    </Box>
  )
}
