// Overview — the dashboard landing page.
//
// A clean Material UI rebuild that composes @mui/* DIRECTLY plus the shared
// `components/mui` building blocks and the existing RTK Query hooks. It shows:
//   - summary StatCards (services up, tables, rows, recent failures),
//   - a compact, non-interactive pipeline DAG preview (features/pipeline
//     ReactFlowDag with controls + minimap off), and
//   - a recent-events / activity feed.
//
// Data only — it never mutates; all reads come from pipelineApi. The React Flow
// DAG is reused untouched via src/features/pipeline.

import PropTypes from 'prop-types'
import { useMemo } from 'react'
import { useNavigate } from 'react-router-dom'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Divider from '@mui/material/Divider'
import Grid from '@mui/material/Grid'
import Stack from '@mui/material/Stack'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'

import HubOutlinedIcon from '@mui/icons-material/HubOutlined'
import LayersOutlinedIcon from '@mui/icons-material/LayersOutlined'
import OpenInNewIcon from '@mui/icons-material/OpenInNew'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'
import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'
import WarningAmberOutlinedIcon from '@mui/icons-material/WarningAmberOutlined'
import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutline'
import ErrorOutlineIcon from '@mui/icons-material/ErrorOutline'
import InfoOutlinedIcon from '@mui/icons-material/InfoOutlined'

import {
  Empty,
  ErrorState,
  Loading,
  PageHeader,
  SectionCard,
  StatCard,
  StatusChip,
  normalizeStatus,
} from '../../components/mui'
import ReactFlowDag from '../../features/pipeline/ReactFlowDag'
import {
  POLL_INTERVALS,
  useGetEventsQuery,
  useGetStatusQuery,
  useGetTablesQuery,
  useGetTopologyQuery,
} from '../../redux/services/pipelineApi'
import { formatNumber, formatRelativeTime } from '../../utils/formatters'
import usePageTitle from '../../hooks/usePageTitle'

// Normalized status buckets (the StatusChip vocabulary).
const RUNNING = new Set(['ok', 'healthy', 'running'])
const BAD = new Set(['error', 'failed', 'down'])
const WARN = new Set(['lagging', 'paused', 'degraded', 'warning'])

const LAYERS = [
  { key: 'bronze', label: 'Bronze', color: '#8C6239' },
  { key: 'silver', label: 'Silver', color: '#7C8DA6' },
  { key: 'gold', label: 'Gold', color: '#ED8A12' },
]

function layerCount(tables, layer) {
  return (tables || []).filter(
    t => (t.namespace || '').toLowerCase() === layer
  ).length
}

// EventDto.category -> a StatusChip status word + a leading icon, so the feed's
// colours come from the same theme.palette.status tokens the DAG uses.
const CATEGORY_STATUS = {
  error: 'failed',
  success: 'ok',
  warning: 'warning',
  info: 'idle',
}
const CATEGORY_ICON = {
  error: ErrorOutlineIcon,
  success: CheckCircleOutlineIcon,
  warning: WarningAmberOutlinedIcon,
  info: InfoOutlinedIcon,
}

/** One row in the recent-activity feed (a real event, newest first). */
function EventRow({ event, divider }) {
  const theme = useTheme()
  const category = event.category || 'info'
  const status = CATEGORY_STATUS[category] || 'idle'
  const Icon = CATEGORY_ICON[category] || InfoOutlinedIcon
  const token = theme.palette.status[normalizeStatus(status)] || {}
  const accent = token.color || theme.palette.text.secondary

  return (
    <Box>
      <Stack direction="row" gap={1.25} alignItems="flex-start" sx={{ py: 1 }}>
        <Box
          sx={{
            mt: 0.25,
            width: 26,
            height: 26,
            flexShrink: 0,
            borderRadius: '50%',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            color: accent,
            backgroundColor: alpha(accent, 0.14),
          }}
        >
          <Icon sx={{ fontSize: 16 }} />
        </Box>
        <Box sx={{ minWidth: 0, flex: 1 }}>
          <Stack
            direction="row"
            alignItems="center"
            justifyContent="space-between"
            gap={1}
          >
            <Typography
              sx={{ fontWeight: 600, fontSize: 12.5 }}
              noWrap
              title={event.title || event.type}
            >
              {event.title || event.type || 'Event'}
            </Typography>
            <Typography
              sx={{ fontSize: 11, color: 'text.secondary', flexShrink: 0 }}
            >
              {formatRelativeTime(event.ts)}
            </Typography>
          </Stack>
          {event.detail ? (
            <Typography
              sx={{ fontSize: 11.5, color: 'text.secondary', mt: 0.25 }}
              noWrap
              title={event.detail}
            >
              {event.detail}
            </Typography>
          ) : null}
          {event.node ? (
            <Typography
              sx={{
                fontSize: 10.5,
                color: 'text.disabled',
                mt: 0.25,
                fontFamily: 'monospace',
              }}
              noWrap
            >
              {event.node}
            </Typography>
          ) : null}
        </Box>
      </Stack>
      {divider ? <Divider /> : null}
    </Box>
  )
}

EventRow.propTypes = {
  event: PropTypes.shape({
    id: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
    dedupeKey: PropTypes.string,
    ts: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
    type: PropTypes.string,
    category: PropTypes.string,
    node: PropTypes.string,
    title: PropTypes.string,
    detail: PropTypes.string,
  }).isRequired,
  divider: PropTypes.bool,
}

/** Fallback activity row, built from node status when there are no events. */
function ActivityRow({ node, divider }) {
  return (
    <Box>
      <Stack
        direction="row"
        alignItems="center"
        justifyContent="space-between"
        gap={1}
        sx={{ py: 1 }}
      >
        <Box sx={{ minWidth: 0 }}>
          <Typography sx={{ fontWeight: 600, fontSize: 12.5 }} noWrap>
            {node.id}
          </Typography>
          <Typography sx={{ fontSize: 11, color: 'text.secondary' }}>
            {formatRelativeTime(node.lastUpdated)}
            {node.rowCount ? ` · ${formatNumber(node.rowCount)} rows` : ''}
          </Typography>
        </Box>
        <StatusChip status={node.status} size="small" />
      </Stack>
      {divider ? <Divider /> : null}
    </Box>
  )
}

ActivityRow.propTypes = {
  node: PropTypes.shape({
    id: PropTypes.string,
    status: PropTypes.string,
    lastUpdated: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
    rowCount: PropTypes.number,
  }).isRequired,
  divider: PropTypes.bool,
}

export default function OverviewPage() {
  usePageTitle('Overview')
  const navigate = useNavigate()

  const { data: topology, isLoading: topoLoading } = useGetTopologyQuery(
    undefined,
    { pollingInterval: POLL_INTERVALS.TOPOLOGY }
  )
  const {
    data: status,
    isError: statusErr,
    isLoading: statusLoading,
  } = useGetStatusQuery(undefined, { pollingInterval: POLL_INTERVALS.FAST })
  const { data: tablesData } = useGetTablesQuery({})
  const { data: events } = useGetEventsQuery(
    {},
    { pollingInterval: POLL_INTERVALS.FAST }
  )

  const tables = useMemo(() => tablesData?.tables || [], [tablesData])
  const eventList = useMemo(
    () => (Array.isArray(events) ? events : []),
    [events]
  )

  // KPIs over the live node-status snapshot.
  const kpis = useMemo(() => {
    const nodes = status?.nodes || []
    const running = nodes.filter(n => RUNNING.has(normalizeStatus(n.status)))
      .length
    const errors = nodes.filter(n => BAD.has(normalizeStatus(n.status))).length
    const warn = nodes.filter(n => WARN.has(normalizeStatus(n.status))).length
    return { total: nodes.length, running, errors, warn }
  }, [status])

  // Total materialized rows across every Iceberg table.
  const totalRows = useMemo(
    () => tables.reduce((sum, t) => sum + (t.rowCount || 0), 0),
    [tables]
  )

  // Recent failures from the event feed (server-categorized).
  const recentFailures = useMemo(
    () => eventList.filter(e => (e.category || '') === 'error').length,
    [eventList]
  )

  // Newest-first feed: prefer real events; fall back to node activity.
  const recentEvents = useMemo(
    () =>
      [...eventList]
        .sort((a, b) => (Date.parse(a.ts) < Date.parse(b.ts) ? 1 : -1))
        .slice(0, 8),
    [eventList]
  )
  const recentActivity = useMemo(
    () =>
      [...(status?.nodes || [])]
        .filter(n => n.lastUpdated)
        .sort((a, b) => (a.lastUpdated < b.lastUpdated ? 1 : -1))
        .slice(0, 8),
    [status]
  )

  return (
    <>
      <PageHeader
        title="Overview"
        subtitle="High-level pipeline health for the HiLabs Datalake POC — streaming Bronze / Silver / Gold over an Iceberg JDBC catalog on MinIO."
        actions={
          <Button
            variant="outlined"
            size="small"
            endIcon={<OpenInNewIcon fontSize="small" />}
            onClick={() => navigate('/pipeline')}
          >
            Full pipeline
          </Button>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        {statusErr ? (
          <Box sx={{ mb: 2 }}>
            <ErrorState />
          </Box>
        ) : null}

        {/* Summary KPI tiles */}
        <Grid container spacing={2}>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Services up"
              value={kpis.running}
              icon={<HubOutlinedIcon fontSize="inherit" />}
              color={kpis.errors > 0 ? 'error' : 'success'}
              sub={`${kpis.total} nodes · ${kpis.errors} error · ${kpis.warn} warning`}
              onClick={() => navigate('/jobs')}
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Tables"
              value={tables.length}
              icon={<TableChartOutlinedIcon fontSize="inherit" />}
              color="info"
              sub={`${layerCount(tables, 'bronze')} bronze · ${layerCount(
                tables,
                'silver'
              )} silver · ${layerCount(tables, 'gold')} gold`}
              onClick={() => navigate('/tables')}
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Rows materialized"
              value={formatNumber(totalRows)}
              icon={<StorageOutlinedIcon fontSize="inherit" />}
              color="secondary"
              sub="across all Iceberg tables"
              onClick={() => navigate('/tables')}
            />
          </Grid>
          <Grid item xs={6} md={3}>
            <StatCard
              label="Recent failures"
              value={recentFailures}
              icon={<WarningAmberOutlinedIcon fontSize="inherit" />}
              color={recentFailures > 0 ? 'error' : 'success'}
              sub={recentFailures > 0 ? 'in the latest events' : 'all clear'}
            />
          </Grid>
        </Grid>

        {/* Layer-breakdown strip */}
        <Box sx={{ mt: 2 }}>
          <SectionCard
            icon={<LayersOutlinedIcon fontSize="inherit" />}
            title="Medallion layers"
            subheader="Bronze raw → Silver FHIR-normalized → Gold denormalized marts"
          >
            <Stack
              direction={{ xs: 'column', sm: 'row' }}
              divider={<Divider orientation="vertical" flexItem />}
              spacing={2}
            >
              {LAYERS.map(l => (
                <Box key={l.key} sx={{ flex: 1, minWidth: 0 }}>
                  <Stack direction="row" alignItems="center" gap={1}>
                    <Box
                      sx={{
                        width: 10,
                        height: 10,
                        borderRadius: '50%',
                        backgroundColor: l.color,
                        flexShrink: 0,
                      }}
                    />
                    <Typography
                      variant="overline"
                      sx={{ color: 'text.secondary' }}
                    >
                      {l.label}
                    </Typography>
                  </Stack>
                  <Typography sx={{ fontSize: 22, fontWeight: 700, mt: 0.25 }}>
                    {layerCount(tables, l.key)}
                  </Typography>
                  <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
                    {l.key === 'bronze'
                      ? 'raw CoW append'
                      : l.key === 'silver'
                        ? 'FHIR-normalized MoR'
                        : 'denormalized marts'}
                  </Typography>
                </Box>
              ))}
            </Stack>
          </SectionCard>
        </Box>

        {/* DAG preview + recent activity */}
        <Grid container spacing={2} sx={{ mt: 0 }}>
          <Grid item xs={12} md={8}>
            <SectionCard
              icon={<HubOutlinedIcon fontSize="inherit" />}
              title="Pipeline DAG"
              subheader="Live topology preview"
              actions={
                <Button
                  size="small"
                  endIcon={<OpenInNewIcon fontSize="small" />}
                  onClick={() => navigate('/pipeline')}
                >
                  Full view
                </Button>
              }
              sx={{ height: 440 }}
              noPadding
            >
              <Box sx={{ height: '100%', minHeight: 320 }}>
                {topoLoading ? (
                  <Loading variant="skeleton" rows={4} rowHeight={56} />
                ) : (
                  <ReactFlowDag
                    topology={topology}
                    status={status}
                    showMiniMap={false}
                    showControls={false}
                  />
                )}
              </Box>
            </SectionCard>
          </Grid>

          <Grid item xs={12} md={4}>
            <SectionCard
              icon={<InfoOutlinedIcon fontSize="inherit" />}
              title="Recent activity"
              subheader={
                recentEvents.length ? 'Latest pipeline events' : 'Node updates'
              }
              sx={{ height: 440 }}
              contentSx={{ overflowY: 'auto', py: 0 }}
            >
              {statusLoading && !recentEvents.length && !recentActivity.length ? (
                <Loading variant="skeleton" rows={6} rowHeight={40} />
              ) : recentEvents.length ? (
                recentEvents.map((e, i) => (
                  <EventRow
                    key={e.dedupeKey || e.id || i}
                    event={e}
                    divider={i < recentEvents.length - 1}
                  />
                ))
              ) : recentActivity.length ? (
                recentActivity.map((n, i) => (
                  <ActivityRow
                    key={n.id}
                    node={n}
                    divider={i < recentActivity.length - 1}
                  />
                ))
              ) : (
                <Empty
                  title="No activity yet"
                  detail="Start the producer to ingest events into the pipeline."
                />
              )}
            </SectionCard>
          </Grid>
        </Grid>
      </Box>
    </>
  )
}
