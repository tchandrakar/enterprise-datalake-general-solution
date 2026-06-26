// OrchestrationsPage — the named-orchestration catalog (docs/04 §7.4), modeled
// 1:1 on TransformsPage. Lists every OrchestrationDefinition (id, name, version,
// component count, enabled toggle), links each row to the URL-routed editor at
// /orchestrations/:id, and supports create / clone / enable / disable / delete /
// run / stop inline. The `enabled` switch deploys/undeploys in place (PUT), like
// the transform switch.

import { useMemo, useState } from 'react'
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
import TextField from '@mui/material/TextField'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'

import AddIcon from '@mui/icons-material/Add'
import ContentCopyIcon from '@mui/icons-material/ContentCopy'
import DeleteOutlineIcon from '@mui/icons-material/DeleteOutline'
import EditOutlinedIcon from '@mui/icons-material/EditOutlined'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import StopIcon from '@mui/icons-material/Stop'
import HubOutlinedIcon from '@mui/icons-material/HubOutlined'

import {
  DataTable,
  ErrorState,
  PageHeader,
  SectionCard,
  StatCard,
} from '../../components/mui'
import {
  useDeleteOrchestrationMutation,
  useGetOrchestrationsQuery,
  useRunOrchestrationMutation,
  useSaveOrchestrationMutation,
  useStopOrchestrationMutation,
} from '../../redux/services/pipelineApi'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'

export default function OrchestrationsPage() {
  usePageTitle('Orchestrations')
  const navigate = useNavigate()
  const [newOpen, setNewOpen] = useState(false)
  const [newName, setNewName] = useState('')

  const { data, isFetching, isError } = useGetOrchestrationsQuery({})
  const [saveOrchestration] = useSaveOrchestrationMutation()
  const [deleteOrchestration] = useDeleteOrchestrationMutation()
  const [runOrchestration] = useRunOrchestrationMutation()
  const [stopOrchestration] = useStopOrchestrationMutation()

  const rows = useMemo(() => data?.orchestrations || [], [data])

  const counts = useMemo(() => {
    const total = rows.length
    const enabled = rows.filter(r => r.enabled).length
    const components = rows.reduce(
      (acc, r) => acc + (r.componentIds?.length || 0),
      0
    )
    return { total, enabled, components }
  }, [rows])

  const toggleEnabled = async row => {
    try {
      await saveOrchestration({
        id: row.id,
        orchestration: { ...row.definition, id: row.id, name: row.name, enabled: !row.enabled },
      }).unwrap()
      showToast({
        type: 'success',
        message: `${row.name} ${row.enabled ? 'disabled' : 'enabled'}.`,
      })
    } catch {
      // baseQuery interceptor already toasts
    }
  }

  const cloneRow = async row => {
    try {
      await saveOrchestration({
        orchestration: {
          name: `${row.name} (copy)`,
          definition: { ...row.definition },
          componentIds: row.componentIds,
          layerOrder: row.layerOrder,
          enabled: false,
        },
      }).unwrap()
      showToast({ type: 'success', message: `Cloned ${row.name}.` })
    } catch {
      // interceptor toasted
    }
  }

  const removeRow = async row => {
    try {
      await deleteOrchestration({ id: row.id }).unwrap()
      showToast({ type: 'success', message: `Deleted ${row.name}.` })
    } catch {
      // interceptor toasted
    }
  }

  const runRow = async row => {
    try {
      await runOrchestration({ id: row.id }).unwrap()
      showToast({ type: 'success', message: `Started ${row.name}.` })
    } catch {
      // interceptor toasted
    }
  }

  const stopRow = async row => {
    try {
      await stopOrchestration({ id: row.id }).unwrap()
      showToast({ type: 'success', message: `Stopped ${row.name}.` })
    } catch {
      // interceptor toasted
    }
  }

  const columns = [
    { field: 'name', headerName: 'Name', minWidth: 200, flex: 1.2 },
    {
      field: 'version',
      headerName: 'Ver',
      minWidth: 70,
      flex: 0.3,
      renderCell: ({ value }) => (
        <Chip label={`v${value ?? 1}`} size="small" variant="outlined" sx={{ height: 22, fontSize: 11 }} />
      ),
    },
    {
      field: 'componentIds',
      headerName: 'Components',
      minWidth: 110,
      flex: 0.5,
      valueGetter: (_v, row) => row.componentIds?.length || 0,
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
      minWidth: 200,
      flex: 0.7,
      sortable: false,
      renderCell: ({ row }) => (
        <Stack direction="row" gap={0.25}>
          <Tooltip title="Run">
            <IconButton
              size="small"
              color="success"
              aria-label="run"
              onClick={e => {
                e.stopPropagation()
                runRow(row)
              }}
            >
              <PlayArrowIcon sx={{ fontSize: 18 }} />
            </IconButton>
          </Tooltip>
          <Tooltip title="Stop">
            <IconButton
              size="small"
              aria-label="stop"
              onClick={e => {
                e.stopPropagation()
                stopRow(row)
              }}
            >
              <StopIcon sx={{ fontSize: 18 }} />
            </IconButton>
          </Tooltip>
          <Tooltip title="Edit">
            <IconButton
              size="small"
              aria-label="edit"
              onClick={e => {
                e.stopPropagation()
                navigate(`/orchestrations/${encodeURIComponent(row.id)}`)
              }}
            >
              <EditOutlinedIcon sx={{ fontSize: 18 }} />
            </IconButton>
          </Tooltip>
          <Tooltip title="Clone">
            <IconButton
              size="small"
              aria-label="clone"
              onClick={e => {
                e.stopPropagation()
                cloneRow(row)
              }}
            >
              <ContentCopyIcon sx={{ fontSize: 16 }} />
            </IconButton>
          </Tooltip>
          <Tooltip title="Delete">
            <IconButton
              size="small"
              color="error"
              aria-label="delete"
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

  const startNew = async () => {
    const name = newName.trim()
    if (!name) return
    setNewOpen(false)
    setNewName('')
    try {
      const saved = await saveOrchestration({
        orchestration: {
          name,
          definition: { componentIds: [], layerOrder: [] },
          componentIds: [],
          enabled: false,
        },
      }).unwrap()
      if (saved?.id) {
        navigate(`/orchestrations/${encodeURIComponent(saved.id)}`)
      }
    } catch {
      // interceptor toasted
    }
  }

  return (
    <Box>
      <PageHeader
        title="Orchestrations"
        subtitle="Named, versioned compositions of components + channels. Edges are derived from declared capabilities; click a row to compose, validate, and run."
        actions={
          <Button
            variant="contained"
            size="small"
            startIcon={<AddIcon />}
            onClick={() => setNewOpen(true)}
          >
            New orchestration
          </Button>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        <Box
          sx={{
            display: 'grid',
            gap: 2,
            gridTemplateColumns: { xs: '1fr 1fr', md: 'repeat(3, 1fr)' },
            mb: 2,
          }}
        >
          <StatCard
            label="Orchestrations"
            value={counts.total}
            icon={<HubOutlinedIcon fontSize="inherit" />}
            color="primary"
          />
          <StatCard
            label="Enabled"
            value={counts.enabled}
            sub={`${counts.total - counts.enabled} disabled`}
            color="success"
          />
          <StatCard label="Components wired" value={counts.components} color="info" />
        </Box>

        {isError ? (
          <Box sx={{ mb: 2 }}>
            <ErrorState />
          </Box>
        ) : null}

        <SectionCard
          title="Orchestration definitions"
          subheader="Each row composes a set of components into one derived, validated DAG."
          noPadding
        >
          <DataTable
            columns={columns}
            rows={rows}
            getRowId={r => r.id}
            loading={isFetching}
            height={560}
            onRowClick={params =>
              navigate(`/orchestrations/${encodeURIComponent(params.row.id)}`)
            }
            emptyTitle="No orchestrations yet"
            emptyDetail="Create one to compose components and channels into a derived pipeline."
          />
        </SectionCard>
      </Box>

      <Dialog open={newOpen} onClose={() => setNewOpen(false)} maxWidth="xs" fullWidth>
        <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
          New orchestration
        </DialogTitle>
        <DialogContent>
          <Typography sx={{ fontSize: 13, color: 'text.secondary', mb: 1.5 }}>
            Give it a name. You will compose its components and wire capabilities
            in the editor.
          </Typography>
          <TextField
            fullWidth
            size="small"
            label="Name"
            value={newName}
            onChange={e => setNewName(e.target.value)}
            onKeyDown={e => e.key === 'Enter' && startNew()}
          />
        </DialogContent>
        <DialogActions>
          <Button size="small" onClick={() => setNewOpen(false)}>
            Cancel
          </Button>
          <Button size="small" variant="contained" onClick={startNew} disabled={!newName.trim()}>
            Create
          </Button>
        </DialogActions>
      </Dialog>
    </Box>
  )
}
