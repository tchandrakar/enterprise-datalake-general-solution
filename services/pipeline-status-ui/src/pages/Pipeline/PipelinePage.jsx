// Pipeline page — rebuilt on @mui/* directly + the shared `components/mui`
// layer. The interactive React Flow DAG, the customize control bar, the
// type-aware drilldown drawer, and the edit dialogs are all KEPT verbatim from
// `src/features/pipeline/*`; this file only re-skins the surrounding page shell
// (header, KPI strip, section cards, state placeholders) with Material UI.
//
// All data still comes from the RTK Query hooks in `redux/services/pipelineApi`
// (unchanged). Status colors are folded through the same `normalizeStatus`
// vocabulary the DAG uses, so the KPI strip matches the node/edge colors.

import { useCallback, useEffect, useMemo, useState } from 'react'

import Box from '@mui/material/Box'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import Stack from '@mui/material/Stack'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'
import AccountTreeOutlinedIcon from '@mui/icons-material/AccountTreeOutlined'
import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutline'
import WarningAmberOutlinedIcon from '@mui/icons-material/WarningAmberOutlined'
import ErrorOutlineIcon from '@mui/icons-material/ErrorOutline'
import HubOutlinedIcon from '@mui/icons-material/HubOutlined'
import FiberManualRecordIcon from '@mui/icons-material/FiberManualRecord'

import {
  ErrorState,
  Loading,
  PageHeader,
  SectionCard,
  StatCard,
  normalizeStatus,
} from '../../components/mui'
import ReactFlowDag from '../../features/pipeline/ReactFlowDag'
import PipelineControlBar from '../../features/pipeline/PipelineControlBar'
import PipelineDrilldownDrawer from '../../features/pipeline/PipelineDrilldownDrawer'
import {
  AddNodeDialog,
  ManageViewsDialog,
  SaveViewDialog,
} from '../../features/pipeline/PipelineDialogs'
import {
  emptyOverlay,
  filterEffective,
  makePaletteNode,
  mergeOverlay,
  overlayAddEdge,
  overlayAddNode,
  overlayInsertNodeOnEdge,
  overlayPayload,
  overlayRemoveEdge,
  overlayRemoveNode,
  overlayRenameNode,
  overlaySetNodeMeta,
  overlaysEqual,
} from '../../features/pipeline/topologyOverlay'
import {
  DEFAULT_PREFS,
  clearPositions,
  deleteView,
  findView,
  loadPositions,
  loadPrefs,
  loadSavedViews,
  savePositions,
  savePrefs,
  saveView,
} from '../../features/pipeline/pipelineStorage'
import showToast from '../../utils/showToast'
import {
  POLL_INTERVALS,
  useGetCustomTopologyQuery,
  useGetStatusQuery,
  useGetTopologyQuery,
  useResetCustomTopologyMutation,
  useSaveCustomTopologyMutation,
} from '../../redux/services/pipelineApi'
import usePageTitle from '../../hooks/usePageTitle'

// Map a normalized status token to one of the KPI buckets shown in the strip.
const HEALTHY = new Set(['ok', 'healthy', 'running', 'idle'])
const WARNING = new Set(['degraded', 'lagging', 'paused', 'warning'])
const CRITICAL = new Set(['down', 'error', 'failed', 'stopped'])

export default function PipelinePage() {
  usePageTitle('Pipeline')
  const theme = useTheme()

  // --- drilldown selection ------------------------------------------------
  const [selectedId, setSelectedId] = useState(null)
  const [drawerOpen, setDrawerOpen] = useState(false)

  // --- view state (localStorage-backed) -----------------------------------
  const [prefs, setPrefs] = useState(() => loadPrefs())
  const [positions, setPositions] = useState(() => loadPositions())
  const [savedViews, setSavedViews] = useState(() => loadSavedViews())
  const [fitSignal, setFitSignal] = useState(0)

  // --- edit state (server overlay) ----------------------------------------
  const [editMode, setEditMode] = useState(false)
  const [draftOverlay, setDraftOverlay] = useState(emptyOverlay())

  // --- dialogs ------------------------------------------------------------
  const [saveViewOpen, setSaveViewOpen] = useState(false)
  const [manageViewsOpen, setManageViewsOpen] = useState(false)
  const [addNodeOpen, setAddNodeOpen] = useState(false)
  // Edge being spliced when "Add node" is opened from an edge "+": null = free add.
  const [insertEdge, setInsertEdge] = useState(null)

  // --- data ---------------------------------------------------------------
  const {
    data: topology,
    isLoading: topoLoading,
    isError: topoErr,
  } = useGetTopologyQuery(undefined, {
    pollingInterval: POLL_INTERVALS.TOPOLOGY,
  })
  const { data: status, isError: statErr } = useGetStatusQuery(undefined, {
    pollingInterval: POLL_INTERVALS.FAST,
  })
  const { data: savedOverlay } = useGetCustomTopologyQuery(undefined, {
    pollingInterval: POLL_INTERVALS.TOPOLOGY,
  })
  const [saveCustomTopology, { isLoading: saving }] =
    useSaveCustomTopologyMutation()
  const [resetCustomTopology, { isLoading: resetting }] =
    useResetCustomTopologyMutation()

  // Seed/refresh the editable draft from the server overlay whenever the saved
  // baseline changes — but never clobber in-progress local edits (dirty).
  useEffect(() => {
    if (!savedOverlay) return
    setDraftOverlay(prev =>
      overlaysEqual(prev, savedOverlay) || overlaysEqual(prev, emptyOverlay())
        ? savedOverlay
        : prev
    )
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [overlayPayload(savedOverlay || emptyOverlay())])

  const dirty = useMemo(
    () => !overlaysEqual(draftOverlay, savedOverlay || emptyOverlay()),
    [draftOverlay, savedOverlay]
  )

  // --- effective (merged + filtered) DAG ----------------------------------
  const statusOf = useCallback(
    nodeId => {
      const live = (status?.nodes || []).find(n => n.id === nodeId)
      return live ? normalizeStatus(live.status) : undefined
    },
    [status]
  )

  const merged = useMemo(
    () => mergeOverlay(topology || { nodes: [], edges: [] }, draftOverlay),
    [topology, draftOverlay]
  )

  const effective = useMemo(
    () =>
      filterEffective(merged, {
        hiddenLayers: prefs.hiddenLayers,
        statusFilter: prefs.statusFilter,
        statusOf,
      }),
    [merged, prefs.hiddenLayers, prefs.statusFilter, statusOf]
  )

  const selectedNode = useMemo(() => {
    if (!selectedId) return null
    const top = (merged.nodes || []).find(n => n.id === selectedId)
    const live = (status?.nodes || []).find(n => n.id === selectedId) || {}
    if (!top) return null
    return { id: top.id, data: { ...top, ...live } }
  }, [selectedId, merged, status])

  // --- KPI strip: counts derived from the merged DAG + live status --------
  const kpis = useMemo(() => {
    const nodes = merged.nodes || []
    let healthy = 0
    let warning = 0
    let critical = 0
    nodes.forEach(n => {
      const token = statusOf(n.id)
      if (!token) return
      if (HEALTHY.has(token)) healthy += 1
      else if (WARNING.has(token)) warning += 1
      else if (CRITICAL.has(token)) critical += 1
    })
    return { total: nodes.length, healthy, warning, critical }
  }, [merged, statusOf])

  // --- view-control handlers (persist to localStorage) --------------------
  const updatePrefs = useCallback(patch => {
    setPrefs(prev => {
      const next = { ...prev, ...patch }
      savePrefs(next)
      return next
    })
  }, [])

  const onRankdirChange = useCallback(
    val => {
      clearPositions() // re-running the layout supersedes manual placement
      setPositions({})
      updatePrefs({ rankdir: val })
      setFitSignal(s => s + 1)
    },
    [updatePrefs]
  )

  const onAutoLayout = useCallback(() => {
    clearPositions()
    setPositions({})
    setFitSignal(s => s + 1)
  }, [])

  const onFitView = useCallback(() => setFitSignal(s => s + 1), [])

  const onToggleLayer = useCallback(
    key =>
      updatePrefs({
        hiddenLayers: prefs.hiddenLayers.includes(key)
          ? prefs.hiddenLayers.filter(k => k !== key)
          : [...prefs.hiddenLayers, key],
      }),
    [prefs.hiddenLayers, updatePrefs]
  )

  const onToggleStatus = useCallback(
    key =>
      updatePrefs({
        statusFilter: prefs.statusFilter.includes(key)
          ? prefs.statusFilter.filter(k => k !== key)
          : [...prefs.statusFilter, key],
      }),
    [prefs.statusFilter, updatePrefs]
  )

  const onPositionsChange = useCallback(map => {
    setPositions(map)
    savePositions(map)
  }, [])

  // --- saved views --------------------------------------------------------
  const onSaveViewConfirm = useCallback(
    name => {
      setSavedViews(saveView(name, positions, prefs))
      showToast({ type: 'success', message: `Saved view “${name}”` })
    },
    [positions, prefs]
  )

  const onApplyView = useCallback(id => {
    const view = findView(id)
    if (!view) return
    const nextPrefs = { ...DEFAULT_PREFS, ...(view.prefs || {}) }
    setPrefs(nextPrefs)
    savePrefs(nextPrefs)
    setPositions(view.positions || {})
    savePositions(view.positions || {})
    setFitSignal(s => s + 1)
    showToast({ type: 'success', message: `Applied view “${view.name}”` })
  }, [])

  const onDeleteView = useCallback(id => setSavedViews(deleteView(id)), [])

  // --- edit-mode handlers (mutate the draft overlay) ----------------------
  // Free add OR insert-on-edge (when edgeContext is present, splice that edge).
  const onAddNodeConfirm = useCallback(
    ({ paletteKey, id, label, edgeContext }) => {
      const node = makePaletteNode(paletteKey, id, label)
      setDraftOverlay(prev =>
        edgeContext
          ? overlayInsertNodeOnEdge(prev, topology, edgeContext, node)
          : overlayAddNode(prev, node)
      )
      setInsertEdge(null)
      setFitSignal(s => s + 1)
    },
    [topology]
  )

  const onNodesDelete = useCallback(
    deleted => {
      setDraftOverlay(prev =>
        (deleted || []).reduce(
          (ov, n) => overlayRemoveNode(ov, topology, n.id),
          prev
        )
      )
    },
    [topology]
  )

  const onEdgesDelete = useCallback(
    deleted => {
      setDraftOverlay(prev =>
        (deleted || []).reduce(
          (ov, e) => overlayRemoveEdge(ov, topology, e.id),
          prev
        )
      )
    },
    [topology]
  )

  const onConnect = useCallback(params => {
    setDraftOverlay(prev => overlayAddEdge(prev, params.source, params.target))
  }, [])

  const onRenameConfirm = useCallback(
    (id, label) =>
      setDraftOverlay(prev => overlayRenameNode(prev, topology, id, label)),
    [topology]
  )

  // Inline delete from a node's "×" affordance (records base removals in overlay).
  const onDeleteNodeInline = useCallback(
    id => {
      setDraftOverlay(prev => overlayRemoveNode(prev, topology, id))
      // If the deleted node is open in the drawer, close it.
      setSelectedId(cur => (cur === id ? null : cur))
    },
    [topology]
  )

  // The edge "+" → open the Add-node dialog pre-targeted to splice this edge.
  const onInsertOnEdge = useCallback(
    edgeId => {
      const edge = (merged.edges || []).find(e => e.id === edgeId)
      if (!edge) return
      setInsertEdge({ id: edge.id, source: edge.source, target: edge.target })
      setAddNodeOpen(true)
    },
    [merged]
  )

  // Persist a node's type-aware Settings (meta) into the overlay.
  const onSaveNodeSettings = useCallback(
    (id, meta) => {
      setDraftOverlay(prev => overlaySetNodeMeta(prev, topology, id, meta))
      showToast({ type: 'success', message: 'Node settings updated' })
    },
    [topology]
  )

  const onSaveTopology = useCallback(async () => {
    try {
      await saveCustomTopology(draftOverlay).unwrap()
      showToast({ type: 'success', message: 'Topology saved' })
    } catch {
      showToast({ type: 'error', message: 'Failed to save topology' })
    }
  }, [draftOverlay, saveCustomTopology])

  const onResetTopology = useCallback(async () => {
    try {
      await resetCustomTopology().unwrap()
      setDraftOverlay(emptyOverlay())
      showToast({ type: 'success', message: 'Topology reset to default' })
    } catch {
      showToast({ type: 'error', message: 'Failed to reset topology' })
    }
  }, [resetCustomTopology])

  // --- node interactions --------------------------------------------------
  // Clicking a node (in either mode) opens its type-aware drilldown drawer. In
  // edit mode the drawer is editable (Settings tab + rename + meta), so the
  // gear button and a body click land in the same place.
  const onNodeClick = useCallback(id => {
    setSelectedId(id)
    setDrawerOpen(true)
  }, [])

  // Gear affordance on a node card → open the drawer (editable in edit mode).
  const onEditNode = useCallback(id => {
    setSelectedId(id)
    setDrawerOpen(true)
  }, [])

  const apiDown = topoErr && !topology
  const apiDegraded = (topoErr || statErr) && !apiDown
  const existingIds = useMemo(
    () => (merged.nodes || []).map(n => n.id),
    [merged]
  )

  // Live API indicator chip shown in the header actions slot.
  const apiChip = apiDown
    ? { color: theme.palette.error.main, label: 'API unreachable' }
    : apiDegraded
      ? { color: theme.palette.warning.main, label: 'Using cached data' }
      : { color: theme.palette.success.main, label: 'Live' }

  return (
    <>
      <PageHeader
        title="Pipeline"
        subtitle="Bronze (CoW append) → Silver (MoR MERGE INTO) → Gold (MoR MERGE INTO). Customize the layout, filter layers/status, or switch on Edit mode to reshape the DAG."
        actions={
          <Stack direction="row" alignItems="center" gap={1} flexWrap="wrap">
            <Chip
              size="small"
              icon={
                <FiberManualRecordIcon
                  style={{ fontSize: 12, color: apiChip.color }}
                />
              }
              label={apiChip.label}
              variant="outlined"
              sx={{
                height: 26,
                fontWeight: 600,
                color: apiChip.color,
                borderColor: alpha(apiChip.color, 0.45),
                backgroundColor: alpha(apiChip.color, 0.1),
                '& .MuiChip-icon': { ml: 0.75 },
              }}
            />
            <Typography variant="caption" color="text.secondary">
              status {POLL_INTERVALS.FAST / 1000}s · topology{' '}
              {POLL_INTERVALS.TOPOLOGY / 1000}s
            </Typography>
          </Stack>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        {/* KPI strip — counts fold through the same status vocabulary as the DAG. */}
        <Grid container spacing={2} sx={{ mb: 2 }}>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Nodes"
              value={kpis.total}
              sub="in the effective DAG"
              icon={<AccountTreeOutlinedIcon fontSize="inherit" />}
              color="info"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Healthy"
              value={kpis.healthy}
              sub="ok · running · idle"
              icon={<CheckCircleOutlineIcon fontSize="inherit" />}
              color="success"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Degraded"
              value={kpis.warning}
              sub="lagging · paused"
              icon={<WarningAmberOutlinedIcon fontSize="inherit" />}
              color="warning"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Down"
              value={kpis.critical}
              sub="error · failed · stopped"
              icon={<ErrorOutlineIcon fontSize="inherit" />}
              color="error"
            />
          </Grid>
        </Grid>

        {/* Customize toolbar — kept verbatim, wrapped in a flush MUI card. */}
        {!apiDown ? (
          <SectionCard noPadding sx={{ mb: 2 }} contentSx={{ p: 1 }}>
            <PipelineControlBar
              rankdir={prefs.rankdir}
              onRankdirChange={onRankdirChange}
              onAutoLayout={onAutoLayout}
              onFitView={onFitView}
              hiddenLayers={prefs.hiddenLayers}
              onToggleLayer={onToggleLayer}
              statusFilter={prefs.statusFilter}
              onToggleStatus={onToggleStatus}
              onSaveView={() => setSaveViewOpen(true)}
              onManageViews={() => setManageViewsOpen(true)}
              savedViewCount={savedViews.length}
              editMode={editMode}
              onToggleEditMode={() => setEditMode(v => !v)}
              onAddNode={() => setAddNodeOpen(true)}
              onSave={onSaveTopology}
              onReset={onResetTopology}
              dirty={dirty}
              saving={saving || resetting}
            />
          </SectionCard>
        ) : null}

        {/* DAG canvas — the interactive React Flow graph, flush inside a card. */}
        <SectionCard
          title="Topology"
          icon={<HubOutlinedIcon fontSize="small" />}
          subheader="Click a node to drill in · drag to rearrange · enable Edit mode to reshape"
          noPadding
        >
          <Box
            sx={{
              height: 'calc(100vh - 420px)',
              minHeight: 420,
              position: 'relative',
              borderTop: t => `1px solid ${t.palette.divider}`,
              borderBottomLeftRadius: t => t.shape.borderRadius,
              borderBottomRightRadius: t => t.shape.borderRadius,
              overflow: 'hidden',
            }}
          >
            {topoLoading ? (
              <Loading variant="skeleton" rows={4} rowHeight={90} />
            ) : apiDown ? (
              <ErrorState />
            ) : (
              <ReactFlowDag
                topology={effective}
                status={status}
                selectedNodeId={selectedId}
                onNodeClick={onNodeClick}
                showMiniMap
                rankdir={prefs.rankdir}
                savedPositions={positions}
                editMode={editMode}
                onPositionsChange={onPositionsChange}
                onConnect={onConnect}
                onNodesDelete={onNodesDelete}
                onEdgesDelete={onEdgesDelete}
                onEditNode={onEditNode}
                onDeleteNode={onDeleteNodeInline}
                onInsertOnEdge={onInsertOnEdge}
                fitSignal={fitSignal}
              />
            )}
          </Box>
        </SectionCard>
      </Box>

      <PipelineDrilldownDrawer
        open={drawerOpen}
        onClose={() => setDrawerOpen(false)}
        node={selectedNode}
        editable={editMode}
        onSaveNodeSettings={onSaveNodeSettings}
        onRenameNode={onRenameConfirm}
      />

      <SaveViewDialog
        open={saveViewOpen}
        onClose={() => setSaveViewOpen(false)}
        onSave={onSaveViewConfirm}
      />
      <ManageViewsDialog
        open={manageViewsOpen}
        onClose={() => setManageViewsOpen(false)}
        views={savedViews}
        onApply={onApplyView}
        onDelete={onDeleteView}
      />
      <AddNodeDialog
        open={addNodeOpen}
        onClose={() => {
          setAddNodeOpen(false)
          setInsertEdge(null)
        }}
        onAdd={onAddNodeConfirm}
        existingIds={existingIds}
        edgeContext={insertEdge}
      />
    </>
  )
}
