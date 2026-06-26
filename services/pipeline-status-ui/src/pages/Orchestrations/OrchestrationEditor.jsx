// OrchestrationEditor — URL-routed editor at /orchestrations/:id, modeled on the
// TransformBuilder validate-and-gate UX (docs/04 §7.1–§7.5). The operator edits
// COMPONENTS + CAPABILITIES; edges are read-only derived output. Saving gates on
// the client validateGraph mirror of R1–R15 (inline Alert); the server re-runs
// it and 400s, so a raw call can't bypass the gate.
//
// Layout:
//   PageHeader (back · Enabled switch · Run · Stop · Save)
//   ViolationsAlert (R1–R15)               — gates Save like TransformBuilder
//   [ Topological order chips ]            — derived dispatch order before run
//   SectionCard: the OrchestrationCanvas (typed handles, compose/wire)
//   SectionCard: Run history
//
// Page chrome from @mui + components/mui; canvas/dialogs from features/pipeline.

import { useCallback, useEffect, useMemo, useState } from 'react'
import { useNavigate, useParams } from 'react-router-dom'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import FormControlLabel from '@mui/material/FormControlLabel'
import IconButton from '@mui/material/IconButton'
import Stack from '@mui/material/Stack'
import Switch from '@mui/material/Switch'
import Typography from '@mui/material/Typography'
import { useTheme } from '@mui/material/styles'

import ArrowBackIcon from '@mui/icons-material/ArrowBack'
import SaveOutlinedIcon from '@mui/icons-material/SaveOutlined'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import StopIcon from '@mui/icons-material/Stop'
import AddIcon from '@mui/icons-material/Add'
import HubOutlinedIcon from '@mui/icons-material/HubOutlined'

import { Loading, PageHeader, SectionCard } from '../../components/mui'
import OrchestrationCanvas from '../../features/pipeline/orchestration/OrchestrationCanvas'
import ComponentDrilldownDrawer from '../../features/pipeline/orchestration/ComponentDrilldownDrawer'
import RunHistoryPanel from '../../features/pipeline/orchestration/RunHistoryPanel'
import ViolationsAlert from '../../features/pipeline/orchestration/ViolationsAlert'
import {
  AddComponentDialog,
  TypeAuthoringDialog,
} from '../../features/pipeline/orchestration/OrchestrationDialogs'
import { deriveGraph } from '../../features/pipeline/orchestration/deriveGraph'
import { validateGraph } from '../../features/pipeline/orchestration/validateGraph'
import {
  addCapabilityForChannel,
  applyWire,
  removeCapabilityIdentity,
} from '../../features/pipeline/orchestration/capabilityEdits'
import {
  POLL_INTERVALS,
  useGetChannelsQuery,
  useGetComponentTypesQuery,
  useGetComponentsQuery,
  useGetJobsQuery,
  useGetOrchestrationQuery,
  useGetOrchestrationRunsQuery,
  useGetStatusQuery,
  useRunOrchestrationMutation,
  useSaveComponentMutation,
  useSaveComponentTypeMutation,
  useSaveOrchestrationMutation,
  useStopOrchestrationMutation,
} from '../../redux/services/pipelineApi'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'

export default function OrchestrationEditor() {
  const { id } = useParams()
  const navigate = useNavigate()
  const theme = useTheme()
  usePageTitle('Edit orchestration')

  // --- data ---------------------------------------------------------------
  const { data: orch, isLoading: loadingOrch } = useGetOrchestrationQuery({ id })
  const { data: componentsData } = useGetComponentsQuery({})
  const { data: channelsData } = useGetChannelsQuery({})
  const { data: typesData } = useGetComponentTypesQuery()
  const { data: jobsData } = useGetJobsQuery()
  const { data: status } = useGetStatusQuery(undefined, {
    pollingInterval: POLL_INTERVALS.FAST,
  })
  const { data: runsData, isFetching: runsFetching } = useGetOrchestrationRunsQuery(
    { id },
    { pollingInterval: POLL_INTERVALS.FAST }
  )

  const [saveOrchestration, { isLoading: saving }] = useSaveOrchestrationMutation()
  const [runOrchestration] = useRunOrchestrationMutation()
  const [stopOrchestration] = useStopOrchestrationMutation()
  const [saveComponent] = useSaveComponentMutation()
  const [saveComponentType] = useSaveComponentTypeMutation()

  const allComponents = useMemo(
    () => componentsData?.components || [],
    [componentsData]
  )
  const channels = useMemo(() => channelsData?.channels || [], [channelsData])
  const componentTypes = useMemo(
    () => typesData?.componentTypes || [],
    [typesData]
  )
  const jobsRegistry = useMemo(() => jobsData?.jobs || [], [jobsData])

  // --- working composition (local, draft) ---------------------------------
  // The set of components in THIS orchestration, with any unsaved capability
  // edits. Seeded from the saved definition's componentIds against the catalog.
  const [working, setWorking] = useState([])
  const [enabled, setEnabled] = useState(false)
  const [hydrated, setHydrated] = useState(false)

  useEffect(() => {
    if (hydrated || !orch || !componentsData) return
    const byId = new Map(allComponents.map(c => [c.id, c]))
    const seeded = (orch.componentIds || [])
      .map(cid => byId.get(cid))
      .filter(Boolean)
    setWorking(seeded)
    setEnabled(!!orch.enabled)
    setHydrated(true)
  }, [hydrated, orch, componentsData, allComponents])

  // --- editor UI state ----------------------------------------------------
  const [editMode, setEditMode] = useState(true)
  const [selectedId, setSelectedId] = useState(null)
  const [drawerOpen, setDrawerOpen] = useState(false)
  const [addOpen, setAddOpen] = useState(false)
  const [authorOpen, setAuthorOpen] = useState(false)
  const [fitSignal, setFitSignal] = useState(0)

  // --- derive + validate (live, on every capability edit) -----------------
  const validateOptions = useMemo(() => ({}), [])

  const graph = useMemo(
    () =>
      deriveGraph(working, channels, {
        componentTypes,
        jobsRegistry,
        validateOptions,
      }),
    [working, channels, componentTypes, jobsRegistry, validateOptions]
  )

  const validation = useMemo(
    () =>
      validateGraph({
        components: working,
        channels,
        componentTypes,
        jobsRegistry,
        options: validateOptions,
      }),
    [working, channels, componentTypes, jobsRegistry, validateOptions]
  )

  const order = validation.order || []

  // --- selected node + its type (for the drilldown) -----------------------
  const selectedNode = useMemo(() => {
    if (!selectedId) return null
    const node = (graph.nodes || []).find(n => n.id === selectedId)
    if (!node) return null
    const live = (status?.nodes || []).find(n => n.id === selectedId) || {}
    return { id: node.id, data: { ...node, ...live } }
  }, [selectedId, graph, status])

  const selectedComponent = useMemo(
    () => working.find(c => c.id === selectedId) || null,
    [working, selectedId]
  )
  const selectedType = useMemo(
    () =>
      selectedComponent
        ? componentTypes.find(t => t.id === selectedComponent.typeId) || null
        : null,
    [selectedComponent, componentTypes]
  )

  // --- compose handlers ---------------------------------------------------
  const onNodeClick = useCallback(id2 => {
    setSelectedId(id2)
    setDrawerOpen(true)
  }, [])

  // A wire drag resolved to compatible ports → capability edit → re-derive.
  const onWire = useCallback(wire => {
    setWorking(prev => applyWire(prev, wire))
    showToast({ type: 'success', message: 'Capability updated — graph re-derived.' })
  }, [])

  const onAddComponent = useCallback(
    spec => {
      // Instantiate a component instance from the chosen type. If a component
      // with this id already exists in the catalog, reuse it; else create a new
      // local instance (Save persists components via the orchestration).
      const existing = allComponents.find(c => c.id === spec.id)
      const instance =
        existing || {
          id: spec.id,
          typeId: spec.typeId,
          kind: spec.kind,
          layer: spec.layer,
          icon: spec.icon,
          label: spec.label,
          capability: {
            emitsTopics: [],
            consumesTopics: { literal: [], pattern: null },
            readsTables: [],
            writesTables: [],
          },
          capabilityMode: 'static',
          meta: spec.meta || {},
          enabled: true,
        }
      setWorking(prev =>
        prev.some(c => c.id === instance.id) ? prev : [...prev, instance]
      )
      setFitSignal(s => s + 1)
    },
    [allComponents]
  )

  const onNodesDelete = useCallback(deleted => {
    const ids = new Set((deleted || []).map(n => n.id))
    setWorking(prev => prev.filter(c => !ids.has(c.id)))
  }, [])

  const onDeleteNodeInline = useCallback(cid => {
    setWorking(prev => prev.filter(c => c.id !== cid))
    setSelectedId(cur => (cur === cid ? null : cur))
  }, [])

  // Capabilities drilldown edits.
  const onAddCapability = useCallback(
    (channel, role) => {
      if (!selectedId) return
      setWorking(prev =>
        prev.map(c =>
          c.id === selectedId ? addCapabilityForChannel(c, channel, role) : c
        )
      )
    },
    [selectedId]
  )

  const onRemoveCapability = useCallback(
    (field, identity) => {
      if (!selectedId) return
      setWorking(prev =>
        prev.map(c =>
          c.id === selectedId
            ? removeCapabilityIdentity(c, field, identity)
            : c
        )
      )
    },
    [selectedId]
  )

  const onChangeMeta = useCallback(
    (key, value) => {
      if (!selectedId) return
      setWorking(prev =>
        prev.map(c =>
          c.id === selectedId
            ? { ...c, meta: { ...(c.meta || {}), [key]: value } }
            : c
        )
      )
    },
    [selectedId]
  )

  const onAuthorType = useCallback(
    async type => {
      try {
        await saveComponentType({ type }).unwrap()
        showToast({ type: 'success', message: `Registered type "${type.id}".` })
      } catch {
        // interceptor toasted
      }
    },
    [saveComponentType]
  )

  // --- save / run / stop --------------------------------------------------
  const onSave = useCallback(async () => {
    if (!validation.ok) {
      showToast({ type: 'error', message: 'Fix the blocking violations first.' })
      return
    }
    try {
      // Components are first-class entities: persist each working component
      // (new instances + capability edits) first, then save the orchestration
      // definition which only references componentIds. Sequential so a failed
      // component (server R1–R7 400) surfaces before the definition is written.
      for (const c of working) {
        await saveComponent({ id: c.id, component: c }).unwrap()
      }
      await saveOrchestration({
        id,
        orchestration: {
          id,
          name: orch?.name,
          enabled,
          componentIds: working.map(c => c.id),
          layerOrder: orch?.layerOrder || [],
        },
      }).unwrap()
      showToast({ type: 'success', message: `Saved ${orch?.name || id}.` })
    } catch {
      // baseQuery interceptor toasts the HTTP error (server 400 violations)
    }
  }, [validation.ok, saveComponent, saveOrchestration, id, orch, enabled, working])

  const onRun = useCallback(async () => {
    if (!validation.ok) {
      showToast({ type: 'error', message: 'Resolve blocking violations before running.' })
      return
    }
    try {
      await runOrchestration({ id }).unwrap()
      showToast({ type: 'success', message: 'Run started in dependency order.' })
    } catch {
      // interceptor toasted
    }
  }, [validation.ok, runOrchestration, id])

  const onStop = useCallback(async () => {
    try {
      await stopOrchestration({ id }).unwrap()
      showToast({ type: 'success', message: 'Stop requested.' })
    } catch {
      // interceptor toasted
    }
  }, [stopOrchestration, id])

  const existingIds = useMemo(() => working.map(c => c.id), [working])

  if (loadingOrch && !hydrated) {
    return (
      <Box sx={{ p: 3 }}>
        <Loading variant="skeleton" rows={6} rowHeight={48} />
      </Box>
    )
  }

  return (
    <Box>
      <PageHeader
        title={
          <Stack direction="row" alignItems="center" gap={1}>
            <IconButton size="small" onClick={() => navigate('/orchestrations')}>
              <ArrowBackIcon sx={{ fontSize: 20 }} />
            </IconButton>
            <span>{orch?.name || 'Orchestration'}</span>
          </Stack>
        }
        subtitle="Edit components and capabilities; edges are derived. Drag from an OUT handle to a compatible IN handle — incompatible targets are non-droppable. Save gates on R1–R15."
        actions={
          <Stack direction="row" gap={1.25} alignItems="center" flexWrap="wrap">
            <FormControlLabel
              control={
                <Switch
                  size="small"
                  checked={enabled}
                  onChange={e => setEnabled(e.target.checked)}
                />
              }
              label={<Typography sx={{ fontSize: 13 }}>Enabled</Typography>}
            />
            <Button
              size="small"
              variant="outlined"
              startIcon={<AddIcon />}
              onClick={() => setAddOpen(true)}
            >
              Add component
            </Button>
            <Button
              size="small"
              variant="outlined"
              color="success"
              startIcon={<PlayArrowIcon />}
              disabled={!validation.ok}
              onClick={onRun}
            >
              Run
            </Button>
            <Button
              size="small"
              variant="outlined"
              startIcon={<StopIcon />}
              onClick={onStop}
            >
              Stop
            </Button>
            <Button
              size="small"
              variant="contained"
              startIcon={<SaveOutlinedIcon />}
              disabled={saving || !validation.ok}
              onClick={onSave}
            >
              {saving ? 'Saving…' : 'Save'}
            </Button>
          </Stack>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        <ViolationsAlert violations={validation.violations} sx={{ mb: 2 }} />

        {/* Derived topological order — the dispatch sequence shown before run. */}
        <SectionCard sx={{ mb: 2 }} title="Derived topological order" icon={<HubOutlinedIcon fontSize="small" />}>
          {order.length === 0 ? (
            <Typography sx={{ fontSize: 12.5, color: 'text.secondary' }}>
              {working.length === 0
                ? 'Add components to compose an orchestration.'
                : 'No valid order (a cycle or no edges) — see violations above.'}
            </Typography>
          ) : (
            <Stack direction="row" gap={1} flexWrap="wrap" alignItems="center">
              {order.map((cid, i) => (
                <Stack key={cid} direction="row" gap={1} alignItems="center">
                  <Chip
                    label={`${i + 1}. ${cid}`}
                    size="small"
                    sx={{ height: 24, fontSize: 11.5 }}
                  />
                  {i < order.length - 1 ? (
                    <Typography sx={{ color: 'text.disabled', fontSize: 14 }}>→</Typography>
                  ) : null}
                </Stack>
              ))}
            </Stack>
          )}
        </SectionCard>

        <SectionCard
          title="Composition"
          subheader="Drag OUT → IN to wire capabilities · click a node for its Capabilities drilldown"
          noPadding
        >
          <Box
            sx={{
              height: 'calc(100vh - 520px)',
              minHeight: 420,
              position: 'relative',
              borderTop: `1px solid ${theme.palette.divider}`,
              overflow: 'hidden',
            }}
          >
            <OrchestrationCanvas
              graph={graph}
              status={status}
              selectedNodeId={selectedId}
              onNodeClick={onNodeClick}
              editMode={editMode}
              rankdir="LR"
              onWire={onWire}
              onNodesDelete={onNodesDelete}
              onEditNode={onNodeClick}
              onDeleteNode={onDeleteNodeInline}
              fitSignal={fitSignal}
            />
          </Box>
          <Stack direction="row" justifyContent="flex-end" sx={{ p: 1 }}>
            <FormControlLabel
              control={
                <Switch
                  size="small"
                  checked={editMode}
                  onChange={e => setEditMode(e.target.checked)}
                />
              }
              label={<Typography sx={{ fontSize: 12.5 }}>Edit mode</Typography>}
            />
          </Stack>
        </SectionCard>

        <SectionCard title="Run history" sx={{ mt: 2 }} noPadding>
          <Box sx={{ p: 1 }}>
            <RunHistoryPanel runs={runsData?.runs || []} loading={runsFetching} />
          </Box>
        </SectionCard>
      </Box>

      <ComponentDrilldownDrawer
        open={drawerOpen}
        onClose={() => setDrawerOpen(false)}
        node={selectedNode}
        componentType={selectedType}
        component={selectedComponent}
        channels={channels}
        editable={editMode}
        onAddCapability={onAddCapability}
        onRemoveCapability={onRemoveCapability}
        onChangeMeta={onChangeMeta}
      />

      <AddComponentDialog
        open={addOpen}
        onClose={() => setAddOpen(false)}
        onAdd={onAddComponent}
        componentTypes={componentTypes}
        existingIds={existingIds}
        onAuthorType={() => {
          setAddOpen(false)
          setAuthorOpen(true)
        }}
      />

      <TypeAuthoringDialog
        open={authorOpen}
        onClose={() => setAuthorOpen(false)}
        onSave={onAuthorType}
      />
    </Box>
  )
}
