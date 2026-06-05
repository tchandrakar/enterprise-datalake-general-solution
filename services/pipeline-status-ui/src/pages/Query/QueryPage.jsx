// QueryPage — Trino SQL console, rebuilt on plain @mui + the shared
// `src/components/mui` page components. A SQL editor (multiline TextField, mono
// font, ⌘/Ctrl+↵ to run), a Run button, the results DataTable, a live
// query-suggestions panel, and a local run history.
//
// Data + behaviour are unchanged from the original: on submit we POST /api/v1/query
// via `useExecuteQueryMutation`; the response (columns + array-of-arrays rows) is
// normalized by pipelineApi into { columns:[name], rows:[obj] } for the grid.
// `?ns=&t=` (set by Table detail's Query button) pre-fills a starter SELECT and,
// when present, enables the "as-of snapshot" picker via `useGetSnapshotsQuery`.
//
// Suggestions are derived live from the Iceberg catalog: one `useGetTablesQuery`
// per layer (bronze/silver/gold) → the pure `buildSuggestions` helper. Nothing is
// hardcoded; the panel reflects whatever tables exist and refetches on the Tables
// tag. In-editor autocomplete data comes from `useGetQuerySchemaQuery`; here we
// surface its table/column counts as a hint rather than wiring a code editor.

import { useMemo, useState } from 'react'
import PropTypes from 'prop-types'
import { useSearchParams } from 'react-router-dom'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import Collapse from '@mui/material/Collapse'
import Divider from '@mui/material/Divider'
import Grid from '@mui/material/Grid'
import IconButton from '@mui/material/IconButton'
import InputAdornment from '@mui/material/InputAdornment'
import List from '@mui/material/List'
import ListItemButton from '@mui/material/ListItemButton'
import ListItemText from '@mui/material/ListItemText'
import MenuItem from '@mui/material/MenuItem'
import Stack from '@mui/material/Stack'
import TextField from '@mui/material/TextField'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha } from '@mui/material/styles'

import AutoAwesomeOutlinedIcon from '@mui/icons-material/AutoAwesomeOutlined'
import ContentCopyIcon from '@mui/icons-material/ContentCopy'
import DataObjectOutlinedIcon from '@mui/icons-material/DataObjectOutlined'
import ExpandMoreIcon from '@mui/icons-material/ExpandMore'
import HistoryOutlinedIcon from '@mui/icons-material/HistoryOutlined'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'
import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'
import TerminalOutlinedIcon from '@mui/icons-material/TerminalOutlined'

import {
  DataTable,
  Empty,
  Loading,
  PageHeader,
  SectionCard,
  StatCard,
} from '../../components/mui'
import { buildSuggestions } from '../../features/query/querySuggestions'
import {
  useExecuteQueryMutation,
  useGetQuerySchemaQuery,
  useGetSnapshotsQuery,
  useGetTablesQuery,
} from '../../redux/services/pipelineApi'
import { formatNumber } from '../../utils/formatters'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'

const DEFAULT_SQL = `SELECT *
FROM lakehouse.gold.provider_360
LIMIT 100`

const MONO =
  '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'

const HISTORY_LIMIT = 12

/** One-line preview of a multi-line statement for the history list. */
function oneLine(sql) {
  return String(sql || '')
    .replace(/\s+/g, ' ')
    .trim()
}

// ---------------------------------------------------------------------------
// SuggestionsCard — fresh @mui rendering of the grouped Trino suggestions.
// Pure presentation around buildSuggestions(); the parent owns catalog fetch +
// editor state. Clicking a row inserts its SQL; the play button inserts + runs.
// ---------------------------------------------------------------------------
function SuggestionGroup({ group, defaultOpen, onInsert, onRun }) {
  const [open, setOpen] = useState(defaultOpen)
  return (
    <Box>
      <Stack
        direction="row"
        alignItems="center"
        gap={0.75}
        onClick={() => setOpen(o => !o)}
        sx={{
          px: 1.5,
          py: 1,
          cursor: 'pointer',
          userSelect: 'none',
          '&:hover': { bgcolor: 'action.hover' },
        }}
      >
        <ExpandMoreIcon
          fontSize="small"
          sx={{
            color: 'text.secondary',
            transition: 'transform 120ms ease',
            transform: open ? 'none' : 'rotate(-90deg)',
          }}
        />
        <Typography
          sx={{
            flex: 1,
            minWidth: 0,
            fontFamily: MONO,
            fontSize: 12.5,
            fontWeight: 700,
            whiteSpace: 'nowrap',
            overflow: 'hidden',
            textOverflow: 'ellipsis',
          }}
        >
          {group.title}
        </Typography>
        <Chip label={group.items.length} size="small" />
      </Stack>
      <Collapse in={open} unmountOnExit>
        <Stack sx={{ pb: 0.5 }}>
          {group.items.map(item => (
            <Stack
              key={item.id}
              direction="row"
              alignItems="center"
              gap={0.5}
              sx={{
                pl: 3,
                pr: 1,
                py: 0.25,
                '&:hover': { bgcolor: 'action.hover' },
              }}
            >
              <Tooltip title={item.sql} placement="right" enterDelay={400}>
                <Box
                  component="button"
                  type="button"
                  onClick={() => onInsert(item.sql)}
                  sx={{
                    flex: 1,
                    minWidth: 0,
                    textAlign: 'left',
                    border: 0,
                    bgcolor: 'transparent',
                    cursor: 'pointer',
                    p: 0.5,
                    color: 'inherit',
                  }}
                >
                  <Typography
                    sx={{ fontSize: 12.5, fontWeight: 600, lineHeight: 1.3 }}
                  >
                    {item.label}
                  </Typography>
                  {item.description ? (
                    <Typography
                      sx={{
                        fontSize: 11,
                        color: 'text.secondary',
                        whiteSpace: 'nowrap',
                        overflow: 'hidden',
                        textOverflow: 'ellipsis',
                      }}
                    >
                      {item.description}
                    </Typography>
                  ) : null}
                </Box>
              </Tooltip>
              <Tooltip title="Insert & run">
                <IconButton
                  size="small"
                  onClick={() => onRun(item.sql)}
                  aria-label={`Run: ${item.label}`}
                >
                  <PlayArrowIcon fontSize="small" />
                </IconButton>
              </Tooltip>
            </Stack>
          ))}
        </Stack>
      </Collapse>
      <Divider />
    </Box>
  )
}
SuggestionGroup.propTypes = {
  group: PropTypes.shape({
    key: PropTypes.string,
    title: PropTypes.string.isRequired,
    items: PropTypes.array.isRequired,
  }).isRequired,
  defaultOpen: PropTypes.bool.isRequired,
  onInsert: PropTypes.func.isRequired,
  onRun: PropTypes.func.isRequired,
}

export default function QueryPage() {
  usePageTitle('Query')
  const [params] = useSearchParams()
  const ns = params.get('ns')
  const t = params.get('t')
  const hasTarget = Boolean(ns && t)

  const seed = useMemo(() => {
    if (hasTarget) return `SELECT *\nFROM lakehouse.${ns}.${t}\nLIMIT 100`
    return DEFAULT_SQL
  }, [hasTarget, ns, t])

  const [sql, setSql] = useState(seed)
  const [asOf, setAsOf] = useState('')
  const [history, setHistory] = useState([])

  const [executeQuery, { data, isLoading, error }] = useExecuteQueryMutation()

  // Live catalog → suggestions. One getTables call per layer; silver/gold may be
  // empty and that is fine. RTK dedupes + refetches on the Tables tag.
  const bronze = useGetTablesQuery({ layer: 'bronze' })
  const silver = useGetTablesQuery({ layer: 'silver' })
  const gold = useGetTablesQuery({ layer: 'gold' })

  // Live schema (catalog→schema→table→columns) — its counts power the hint line.
  const { data: schemaData } = useGetQuerySchemaQuery()

  // As-of time-travel: snapshots are only addressable for a concrete table, so we
  // only fetch (and show the picker) when the page was opened with ?ns=&t=.
  const { data: snapData } = useGetSnapshotsQuery(
    { namespace: ns, table: t },
    { skip: !hasTarget }
  )
  const snapshots = snapData?.snapshots || []

  const tablesLoading = bronze.isLoading || silver.isLoading || gold.isLoading

  const suggestionGroups = useMemo(() => {
    const tables = [
      ...(bronze.data?.tables || []),
      ...(silver.data?.tables || []),
      ...(gold.data?.tables || []),
    ]
    return buildSuggestions(tables)
  }, [bronze.data, silver.data, gold.data])

  const pushHistory = text => {
    const entry = oneLine(text)
    if (!entry) return
    setHistory(prev =>
      [entry, ...prev.filter(h => h !== entry)].slice(0, HISTORY_LIMIT)
    )
  }

  const runSql = async text => {
    if (!text || !text.trim()) {
      showToast({ type: 'warning', message: 'Enter a SQL statement first.' })
      return
    }
    pushHistory(text)
    try {
      await executeQuery({
        sql: text,
        limit: 100,
        ...(hasTarget && asOf ? { asOfSnapshotId: asOf } : {}),
      }).unwrap()
    } catch {
      // interceptor already toasted
    }
  }

  const onRun = () => runSql(sql)
  const onInsertSuggestion = nextSql => setSql(nextSql)
  const onRunSuggestion = nextSql => {
    setSql(nextSql)
    runSql(nextSql)
  }

  const onEditorKeyDown = e => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
      e.preventDefault()
      runSql(sql)
    }
  }

  const onCopySql = async () => {
    try {
      await navigator.clipboard.writeText(sql)
      showToast({ type: 'success', message: 'SQL copied to clipboard.' })
    } catch {
      showToast({ type: 'error', message: 'Could not copy SQL.' })
    }
  }

  const columns = (data?.columns || []).map(c => ({
    field: c,
    headerName: c,
    minWidth: 140,
    flex: 1,
  }))
  const rows = data?.rows || []

  const errMessage = data?.errorMessage || error?.data?.message
  const hasResult = Boolean(data && !data.errorMessage)
  const tableCount = bronze.data?.tables
    ? (bronze.data.tables.length || 0) +
      (silver.data?.tables?.length || 0) +
      (gold.data?.tables?.length || 0)
    : schemaData?.tableCount

  return (
    <>
      <PageHeader
        title="SQL console"
        subtitle="Trino over the lakehouse catalog · namespaces bronze / silver / gold. Time-travel with FOR VERSION AS OF."
        actions={
          <Button
            onClick={onRun}
            variant="contained"
            startIcon={<PlayArrowIcon />}
            disabled={isLoading}
          >
            {isLoading ? 'Running…' : 'Run query'}
          </Button>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        {/* KPI strip — last-run stats + live catalog size. */}
        <Grid container spacing={2} sx={{ mb: 2 }}>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Rows returned"
              value={hasResult ? formatNumber(rows.length) : '—'}
              sub={data?.truncated ? 'truncated' : ''}
              icon={<DataObjectOutlinedIcon fontSize="inherit" />}
              color="info"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Duration"
              value={hasResult ? `${data?.durationMs ?? '?'} ms` : '—'}
              sub={hasResult ? 'last run' : 'no runs yet'}
              icon={<TerminalOutlinedIcon fontSize="inherit" />}
              color="primary"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Catalog tables"
              value={tableCount != null ? formatNumber(tableCount) : '—'}
              sub="bronze · silver · gold"
              icon={<TableChartOutlinedIcon fontSize="inherit" />}
              color="secondary"
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Columns indexed"
              value={
                schemaData?.columnCount != null
                  ? formatNumber(schemaData.columnCount)
                  : '—'
              }
              sub="autocomplete schema"
              icon={<AutoAwesomeOutlinedIcon fontSize="inherit" />}
              color="success"
            />
          </Grid>
        </Grid>

        <Grid container spacing={2}>
          {/* Left column: editor + results. */}
          <Grid item xs={12} lg={8}>
            <SectionCard
              title="Editor"
              icon={<TerminalOutlinedIcon fontSize="inherit" />}
              subheader={
                schemaData?.tableCount
                  ? `Autocomplete ready · ⌘/Ctrl+↵ to run`
                  : '⌘/Ctrl+↵ to run'
              }
              actions={
                <Stack direction="row" alignItems="center" gap={1}>
                  {hasTarget ? (
                    <TextField
                      select
                      size="small"
                      label="As of"
                      value={asOf}
                      onChange={e => setAsOf(e.target.value)}
                      sx={{ minWidth: 200 }}
                    >
                      <MenuItem value="">
                        <em>Current</em>
                      </MenuItem>
                      {snapshots.map(s => (
                        <MenuItem
                          key={s.snapshotId}
                          value={String(s.snapshotId)}
                        >
                          {`${s.operation || 'snapshot'} · ${
                            s.committedAt
                              ? new Date(s.committedAt).toLocaleString()
                              : s.snapshotId
                          }`}
                        </MenuItem>
                      ))}
                    </TextField>
                  ) : null}
                  <Tooltip title="Copy SQL">
                    <IconButton size="small" onClick={onCopySql} aria-label="Copy SQL">
                      <ContentCopyIcon fontSize="small" />
                    </IconButton>
                  </Tooltip>
                </Stack>
              }
              sx={{ mb: 2 }}
            >
              <TextField
                value={sql}
                onChange={e => setSql(e.target.value)}
                onKeyDown={onEditorKeyDown}
                multiline
                minRows={8}
                maxRows={18}
                fullWidth
                placeholder="SELECT … FROM lakehouse.gold.provider_360 LIMIT 100"
                spellCheck={false}
                InputProps={{
                  sx: {
                    fontFamily: MONO,
                    fontSize: 13,
                    lineHeight: 1.6,
                    alignItems: 'flex-start',
                  },
                  startAdornment: (
                    <InputAdornment
                      position="start"
                      sx={{ mt: 1.25, mr: 1, alignSelf: 'flex-start' }}
                    >
                      <DataObjectOutlinedIcon
                        fontSize="small"
                        sx={{ color: 'text.disabled' }}
                      />
                    </InputAdornment>
                  ),
                }}
              />
              <Stack
                direction="row"
                justifyContent="space-between"
                alignItems="center"
                flexWrap="wrap"
                gap={1}
                sx={{ mt: 1.5 }}
              >
                <Typography
                  sx={{ color: 'text.secondary', fontSize: 12, minHeight: 18 }}
                >
                  {errMessage ? (
                    <Box component="span" sx={{ color: 'error.main' }}>
                      {errMessage}
                    </Box>
                  ) : hasResult ? (
                    `${formatNumber(rows.length)} rows · ${
                      data?.durationMs ?? '?'
                    } ms${data?.truncated ? ' · truncated' : ''}`
                  ) : (
                    'Type a statement or pick a suggestion · ⌘/Ctrl+↵ to run'
                  )}
                </Typography>
                <Button
                  onClick={onRun}
                  variant="contained"
                  size="small"
                  startIcon={<PlayArrowIcon />}
                  disabled={isLoading}
                >
                  {isLoading ? 'Running…' : 'Run query'}
                </Button>
              </Stack>
            </SectionCard>

            <SectionCard
              title="Results"
              icon={<TableChartOutlinedIcon fontSize="inherit" />}
              subheader={
                hasResult
                  ? `${formatNumber(rows.length)} rows · ${columns.length} columns`
                  : undefined
              }
              noPadding
            >
              <DataTable
                columns={columns}
                rows={rows}
                getRowId={r => r.__id}
                loading={isLoading}
                height={520}
                emptyTitle={errMessage ? 'Query failed' : 'No results yet'}
                emptyDetail={
                  errMessage ||
                  'Run a statement to see rows here. Pick a suggestion on the right to start.'
                }
              />
            </SectionCard>
          </Grid>

          {/* Right column: suggestions + history. */}
          <Grid item xs={12} lg={4}>
            <Stack spacing={2} sx={{ position: { lg: 'sticky' }, top: 16 }}>
              <SectionCard
                title="Suggestions"
                icon={<StorageOutlinedIcon fontSize="inherit" />}
                subheader="Live from the Iceberg catalog"
                noPadding
                contentSx={{ maxHeight: 460, overflowY: 'auto' }}
              >
                {tablesLoading && !suggestionGroups.length ? (
                  <Loading variant="skeleton" rows={6} rowHeight={28} />
                ) : suggestionGroups.length ? (
                  suggestionGroups.map((group, i) => (
                    <SuggestionGroup
                      key={group.key}
                      group={group}
                      defaultOpen={i === 0}
                      onInsert={onInsertSuggestion}
                      onRun={onRunSuggestion}
                    />
                  ))
                ) : (
                  <Empty
                    title="No tables yet"
                    detail="Suggestions appear once Iceberg tables are ingested."
                    icon={<TableChartOutlinedIcon fontSize="inherit" />}
                  />
                )}
              </SectionCard>

              <SectionCard
                title="History"
                icon={<HistoryOutlinedIcon fontSize="inherit" />}
                actions={
                  history.length ? (
                    <Button size="small" onClick={() => setHistory([])}>
                      Clear
                    </Button>
                  ) : undefined
                }
                noPadding
              >
                {history.length ? (
                  <List dense disablePadding sx={{ maxHeight: 280, overflowY: 'auto' }}>
                    {history.map((h, i) => (
                      <ListItemButton
                        // eslint-disable-next-line react/no-array-index-key
                        key={`${i}-${h.slice(0, 24)}`}
                        onClick={() => setSql(h)}
                        sx={theme => ({
                          borderLeft: `2px solid ${alpha(
                            theme.palette.primary.main,
                            0.35
                          )}`,
                        })}
                      >
                        <ListItemText
                          primary={h}
                          primaryTypographyProps={{
                            noWrap: true,
                            sx: { fontFamily: MONO, fontSize: 12 },
                          }}
                        />
                        <Tooltip title="Insert & run">
                          <IconButton
                            edge="end"
                            size="small"
                            onClick={e => {
                              e.stopPropagation()
                              onRunSuggestion(h)
                            }}
                            aria-label="Run from history"
                          >
                            <PlayArrowIcon fontSize="small" />
                          </IconButton>
                        </Tooltip>
                      </ListItemButton>
                    ))}
                  </List>
                ) : (
                  <Empty
                    title="No history yet"
                    detail="Statements you run this session show up here."
                    icon={<HistoryOutlinedIcon fontSize="inherit" />}
                  />
                )}
              </SectionCard>
            </Stack>
          </Grid>
        </Grid>
      </Box>
    </>
  )
}
