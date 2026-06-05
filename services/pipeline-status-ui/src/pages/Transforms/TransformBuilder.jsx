// TransformBuilder — URL-routed editor at /transforms/:id (":id" may be "new"
// with ?layer=silver|gold), rebuilt on plain @mui + the shared
// `src/components/mui` page components. The layer is LOCKED for the lifetime of
// the editor: for an existing def it comes from the loaded definition, for a new
// one from the query param. State is local; Save builds the TransformDefinition
// JSON and POSTs (new) / PUTs (existing) via useSaveTransformMutation, validating
// the backend invariants client-side first and surfacing inline errors.
//
// All editor state, hydration, auto-seed of pass-through rows, coverage, and
// validation are unchanged from the original — only the presentation moved from
// the legacy design-adapter to @mui + components/mui.

import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useNavigate, useParams, useSearchParams } from 'react-router-dom'

import Alert from '@mui/material/Alert'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import FormControlLabel from '@mui/material/FormControlLabel'
import IconButton from '@mui/material/IconButton'
import Stack from '@mui/material/Stack'
import Switch from '@mui/material/Switch'
import Tab from '@mui/material/Tab'
import Tabs from '@mui/material/Tabs'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'

import ArrowBackIcon from '@mui/icons-material/ArrowBack'
import SaveOutlinedIcon from '@mui/icons-material/SaveOutlined'

import { Loading, PageHeader, SectionCard } from '../../components/mui'
import {
  useGetTablesQuery,
  useGetTransformQuery,
  useSaveTransformMutation,
} from '../../redux/services/pipelineApi'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'
import SourceTab from './SourceTab'
import SchemaMappingTab from './SchemaMappingTab'
import SourceColumnsLoader from './SourceColumnsLoader'
import {
  SOURCE_LAYER,
  coverageSummary,
  validateDefinition,
} from './transformConstants'

const MONO =
  '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'

let RID_SEQ = 0
const nextRid = () => `c${(RID_SEQ += 1)}`

/** API column → internal grid row (adds a stable _rid; '' agg for "none"). */
const toRow = c => ({
  _rid: nextRid(),
  name: c.name || '',
  type: c.type || 'string',
  nullable: c.nullable !== false,
  agg: c.agg || '',
  expr: c.expr || '',
})

/** internal grid row → API column ('' agg → null). */
const toColumn = r => ({
  name: r.name,
  type: r.type,
  nullable: r.nullable !== false,
  expr: r.expr,
  agg: r.agg ? r.agg : null,
})

export default function TransformBuilder() {
  const { id } = useParams()
  const [params] = useSearchParams()
  const navigate = useNavigate()
  const isNew = id === 'new'

  const { data: loaded, isLoading: loadingDef } = useGetTransformQuery(
    { id },
    { skip: isNew }
  )
  const [saveTransform, { isLoading: saving }] = useSaveTransformMutation()

  // Layer: locked. New → from ?layer (default silver). Existing → from def.
  const routeLayer = params.get('layer') === 'gold' ? 'gold' : 'silver'

  // --- editor state ---------------------------------------------------------
  const [layer, setLayer] = useState(routeLayer)
  const [targetTable, setTargetTable] = useState('')
  const [filter, setFilter] = useState('')
  const [enabled, setEnabled] = useState(false)
  const [sources, setSources] = useState([])
  const [columns, setColumns] = useState([]) // rows carry _rid
  const [grain, setGrain] = useState([])
  const [mergeKeys, setMergeKeys] = useState([])
  const [writeMode, setWriteMode] = useState('merge')
  const [activeRid, setActiveRid] = useState(null)
  const [hydrated, setHydrated] = useState(false)
  const [tab, setTab] = useState('source')

  // Fetched source schemas. `sourceColumns`: alias -> [colName] feeds the save
  // gate + coverage indicator. `sourceMeta`: alias -> [{name,type,nullable}]
  // carries the type/nullable needed to seed pass-through rows.
  const [sourceColumns, setSourceColumns] = useState({})
  const [sourceMeta, setSourceMeta] = useState({})

  // Latest columns kept in a ref so the (alias-keyed) seed effect can read them
  // without re-running every keystroke in the grid.
  const columnsRef = useRef(columns)
  columnsRef.current = columns

  usePageTitle(isNew ? 'New transform' : 'Edit transform')

  // Hydrate once from the loaded definition (existing) or seed a blank (new).
  useEffect(() => {
    if (hydrated) return
    if (isNew) {
      setLayer(routeLayer)
      setTargetTable(`${routeLayer}.`)
      setWriteMode('merge')
      setEnabled(false)
      const seedRow = toRow({ name: '', type: 'string', nullable: true, expr: '' })
      setColumns([seedRow])
      setActiveRid(seedRow._rid)
      setHydrated(true)
    } else if (loaded) {
      setLayer(loaded.layer)
      setTargetTable(loaded.targetTable || `${loaded.layer}.`)
      setFilter(loaded.filter || '')
      setEnabled(!!loaded.enabled)
      setSources(loaded.sources || [])
      const rows = (loaded.columns || []).map(toRow)
      setColumns(rows)
      setActiveRid(rows[0]?._rid ?? null)
      setGrain(loaded.grain || [])
      setMergeKeys(loaded.mergeKeys || [])
      setWriteMode(loaded.writeMode || 'merge')
      setHydrated(true)
    }
  }, [isNew, loaded, routeLayer, hydrated])

  // Live upstream table list for the Source tab (bronze for silver, etc.).
  const upstream = SOURCE_LAYER[layer] || 'bronze'
  const { data: tablesData, isLoading: tablesLoading } = useGetTablesQuery({
    layer: upstream,
  })

  const addColumn = () => {
    const row = toRow({ name: '', type: 'string', nullable: true, expr: '' })
    setColumns(prev => [...prev, row])
    setActiveRid(row._rid)
  }

  // Aliases that currently belong to a source. Used to prune schemas of removed
  // sources so coverage never demands a column from a table the user dropped.
  const liveAliases = useMemo(
    () => new Set(sources.map(s => s.alias).filter(Boolean)),
    [sources]
  )

  // Each SourceColumnsLoader reports its table's columns up here. Stable so the
  // loader effect doesn't refire on unrelated re-renders.
  const handleSourceColumns = useCallback((alias, cols) => {
    if (!alias) return
    setSourceColumns(prev => {
      const names = cols.map(c => c.name)
      const cur = prev[alias]
      if (cur && cur.length === names.length && cur.every((n, i) => n === names[i])) {
        return prev // unchanged — avoid a needless re-render / effect loop
      }
      return { ...prev, [alias]: names }
    })
    setSourceMeta(prev => ({ ...prev, [alias]: cols }))
  }, [])

  /**
   * Append a PASS-THROUGH target row for every source column not already
   * referenced by some existing column's expr (dedupe by coverage, not by target
   * name). Returns the number of rows added. Pure w.r.t. current state via the
   * ref so it can be reused by both the auto-seed effect and the manual button.
   */
  const seedPassThroughRows = useCallback(() => {
    const current = columnsRef.current
    const existingNames = new Set(
      current.map(c => (c.name || '').toLowerCase()).filter(Boolean)
    )
    const { missing } = coverageSummary(current, sourceColumns)
    if (!missing.length) return 0

    const additions = []
    missing.forEach(token => {
      const dot = token.indexOf('.')
      const alias = token.slice(0, dot)
      const colName = token.slice(dot + 1)
      const meta = (sourceMeta[alias] || []).find(c => c.name === colName)
      // Default target name = the source column name; suffix the alias if that
      // base name is already taken so we never create a duplicate column.
      let targetName = colName
      if (existingNames.has(targetName.toLowerCase())) targetName = `${colName}_${alias}`
      existingNames.add(targetName.toLowerCase())
      additions.push(
        toRow({
          name: targetName,
          type: meta?.type,
          nullable: meta?.nullable,
          expr: `${alias}.${colName}`,
          agg: '',
        })
      )
    })

    if (additions.length) {
      setColumns(prev => {
        // Drop a lone blank seed row (the "new" placeholder) once real columns land.
        const base =
          prev.length === 1 && !prev[0].name && !prev[0].expr ? [] : prev
        return [...base, ...additions]
      })
    }
    return additions.length
  }, [sourceColumns, sourceMeta])

  // Prune schemas for sources the user removed (keeps coverage honest).
  useEffect(() => {
    setSourceColumns(prev => {
      const next = Object.fromEntries(
        Object.entries(prev).filter(([alias]) => liveAliases.has(alias))
      )
      return Object.keys(next).length === Object.keys(prev).length ? prev : next
    })
    setSourceMeta(prev => {
      const next = Object.fromEntries(
        Object.entries(prev).filter(([alias]) => liveAliases.has(alias))
      )
      return Object.keys(next).length === Object.keys(prev).length ? prev : next
    })
  }, [liveAliases])

  // Auto-seed pass-through rows whenever a source's schema arrives/changes.
  useEffect(() => {
    seedPassThroughRows()
  }, [seedPassThroughRows])

  // Build the API definition from current state.
  const definition = useMemo(
    () => ({
      ...(loaded && !isNew ? { id: loaded.id } : {}),
      layer,
      targetTable,
      sources,
      grain,
      columns: columns.map(toColumn),
      mergeKeys,
      writeMode,
      filter: filter || null,
      enabled,
    }),
    [
      loaded,
      isNew,
      layer,
      targetTable,
      sources,
      grain,
      columns,
      mergeKeys,
      writeMode,
      filter,
      enabled,
    ]
  )

  const validation = useMemo(
    () => validateDefinition(definition, sourceColumns),
    [definition, sourceColumns]
  )

  // Coverage for the indicator (same matcher as the save gate, so they agree).
  const coverage = useMemo(
    () => coverageSummary(columns, sourceColumns),
    [columns, sourceColumns]
  )

  const onSave = async () => {
    if (!validation.ok) {
      showToast({ type: 'error', message: 'Fix the validation errors first.' })
      return
    }
    try {
      const saved = await saveTransform({
        id: isNew ? undefined : id,
        definition,
      }).unwrap()
      showToast({ type: 'success', message: `Saved ${definition.targetTable}.` })
      if (isNew && saved?.id) {
        navigate(`/transforms/${encodeURIComponent(saved.id)}`, { replace: true })
      }
    } catch {
      // baseQuery interceptor toasts the HTTP error (e.g. backend 400 invariant)
    }
  }

  if (!isNew && loadingDef && !hydrated) {
    return (
      <Box sx={{ p: 3 }}>
        <Loading variant="skeleton" rows={6} rowHeight={48} />
      </Box>
    )
  }

  return (
    <Box>
      {/* Headless: one hook-caller per source feeds columns up (rules-of-hooks
          safe). Kept outside the tabs so they stay mounted across tab switches. */}
      {sources.map(s => (
        <SourceColumnsLoader
          key={s.table}
          source={s}
          onColumns={handleSourceColumns}
        />
      ))}

      <PageHeader
        title={
          <Stack direction="row" alignItems="center" gap={1}>
            <IconButton size="small" onClick={() => navigate('/transforms')}>
              <ArrowBackIcon sx={{ fontSize: 20 }} />
            </IconButton>
            <span>{isNew ? 'New transform' : `Edit ${definition.targetTable}`}</span>
          </Stack>
        }
        subtitle={`Layer ${layer} (locked) · reads from ${upstream}. Build the source join, target schema, grain, and merge keys.`}
        actions={
          <Stack direction="row" gap={1.5} alignItems="center" flexWrap="wrap">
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
              variant="contained"
              size="small"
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
        <SectionCard sx={{ mb: 2 }}>
          <Stack direction="row" gap={2} flexWrap="wrap" alignItems="flex-start">
            <TextField
              label="Target table"
              size="small"
              value={targetTable}
              onChange={e => setTargetTable(e.target.value)}
              helperText={`Must be in the ${layer}.* namespace`}
              sx={{ width: 280 }}
            />
            <TextField
              label="Filter (optional)"
              size="small"
              value={filter}
              onChange={e => setFilter(e.target.value)}
              placeholder="a.status = 'ACTIVE'"
              InputProps={{ sx: { fontFamily: MONO, fontSize: 12.5 } }}
              sx={{ flex: 1, minWidth: 260 }}
            />
          </Stack>
        </SectionCard>

        {!validation.ok ? (
          <Alert severity="warning" sx={{ mb: 2 }}>
            <Stack gap={0.25}>
              {validation.errors.map(err => (
                <Typography key={err} sx={{ fontSize: 12.5 }}>
                  {err}
                </Typography>
              ))}
            </Stack>
          </Alert>
        ) : null}

        <SectionCard noPadding>
          <Box sx={{ borderBottom: 1, borderColor: 'divider', px: 1 }}>
            <Tabs
              value={tab}
              onChange={(_e, val) => setTab(val)}
              sx={{ minHeight: 44 }}
            >
              <Tab
                value="source"
                label="Source"
                sx={{ textTransform: 'none', minHeight: 44 }}
              />
              <Tab
                value="schema"
                label="Schema & mapping"
                sx={{ textTransform: 'none', minHeight: 44 }}
              />
            </Tabs>
          </Box>
          <Box sx={{ p: 2 }}>
            {/* Both tabs stay mounted so editor state (selection, expressions)
                survives tab switches; only the inactive one is hidden. */}
            <Box sx={{ display: tab === 'source' ? 'block' : 'none' }}>
              <SourceTab
                layer={layer}
                sources={sources}
                availableTables={tablesData?.tables || []}
                tablesLoading={tablesLoading}
                onSourcesChange={setSources}
              />
            </Box>
            <Box sx={{ display: tab === 'schema' ? 'block' : 'none' }}>
              <SchemaMappingTab
                columns={columns}
                grain={grain}
                mergeKeys={mergeKeys}
                writeMode={writeMode}
                activeRid={activeRid}
                coverage={coverage}
                onResyncSourceColumns={seedPassThroughRows}
                onColumnsChange={setColumns}
                onGrainChange={setGrain}
                onMergeKeysChange={setMergeKeys}
                onWriteModeChange={setWriteMode}
                onActiveRidChange={setActiveRid}
                onAddColumn={addColumn}
              />
            </Box>
          </Box>
        </SectionCard>
      </Box>
    </Box>
  )
}
