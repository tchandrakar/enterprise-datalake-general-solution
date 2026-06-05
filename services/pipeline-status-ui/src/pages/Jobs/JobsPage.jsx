// Jobs page — Spark jobs / batch history.
//
// Rebuilt on @mui DIRECTLY + the shared `src/components/mui` page components.
// Lists the streaming applications submitted to spark://spark-master:7077
// (lifecycle routes through control-plane-api → Spark Master REST), with a KPI
// strip summarizing job states, a DataTable of jobs (kind, status, driver,
// started) using StatusChip, and per-row lifecycle actions (start / stop /
// restart). Reuses the jobs RTK hooks; does NOT modify redux/*.

import { useMemo } from 'react'
import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import RefreshIcon from '@mui/icons-material/Refresh'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import StopIcon from '@mui/icons-material/Stop'
import RestartAltIcon from '@mui/icons-material/RestartAlt'
import BoltIcon from '@mui/icons-material/Bolt'
import PlayCircleOutlineIcon from '@mui/icons-material/PlayCircleOutline'
import PauseCircleOutlineIcon from '@mui/icons-material/PauseCircleOutline'
import ErrorOutlineIcon from '@mui/icons-material/ErrorOutline'

import {
  PageHeader,
  StatCard,
  SectionCard,
  DataTable,
  StatusChip,
  ErrorState,
  normalizeStatus,
} from '../../components/mui'
import {
  useGetJobsQuery,
  useJobActionMutation,
  POLL_INTERVALS,
} from '../../redux/services/pipelineApi'
import { formatRelativeTime } from '../../utils/formatters'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'

const RUNNING_STATES = new Set(['ok', 'healthy', 'running'])

// --- per-row lifecycle actions -----------------------------------------------

function JobActions({ jobId, status = '' }) {
  const [doAction, { isLoading }] = useJobActionMutation()

  const run = async action => {
    try {
      await doAction({ jobId, action }).unwrap()
      showToast({ type: 'success', message: `Job ${action} sent.` })
    } catch {
      // request interceptor already surfaced the error toast
    }
  }

  const running = RUNNING_STATES.has(normalizeStatus(status))

  return (
    <Stack direction="row" gap={0.5} alignItems="center">
      {running ? (
        <Tooltip title="Stop job">
          <span>
            <Button
              size="small"
              variant="outlined"
              color="warning"
              startIcon={<StopIcon />}
              onClick={() => run('stop')}
              disabled={isLoading}
            >
              Stop
            </Button>
          </span>
        </Tooltip>
      ) : (
        <Tooltip title="Start job">
          <span>
            <Button
              size="small"
              variant="contained"
              startIcon={<PlayArrowIcon />}
              onClick={() => run('start')}
              disabled={isLoading}
            >
              Start
            </Button>
          </span>
        </Tooltip>
      )}
      <Tooltip title="Restart job">
        <span>
          <Button
            size="small"
            variant="outlined"
            startIcon={<RestartAltIcon />}
            onClick={() => run('restart')}
            disabled={isLoading}
          >
            Restart
          </Button>
        </span>
      </Tooltip>
    </Stack>
  )
}
JobActions.propTypes = {
  jobId: PropTypes.string.isRequired,
  status: PropTypes.string,
}

// --- column model ------------------------------------------------------------

const columns = [
  {
    field: 'name',
    headerName: 'Job',
    minWidth: 220,
    flex: 1.3,
    renderCell: ({ value, row }) => (
      <Box sx={{ minWidth: 0, py: 0.5 }}>
        <Typography
          variant="body2"
          sx={{ fontWeight: 600, lineHeight: 1.2 }}
          noWrap
        >
          {value}
        </Typography>
        {row.id && row.id !== value ? (
          <Typography
            variant="caption"
            color="text.secondary"
            sx={{ fontFamily: 'monospace' }}
            noWrap
          >
            {row.id}
          </Typography>
        ) : null}
      </Box>
    ),
  },
  { field: 'kind', headerName: 'Kind', minWidth: 130, flex: 0.6 },
  {
    field: 'status',
    headerName: 'Status',
    minWidth: 130,
    flex: 0.6,
    renderCell: ({ value }) => <StatusChip status={value} size="small" />,
  },
  {
    field: 'driver',
    headerName: 'Driver',
    minWidth: 150,
    flex: 0.8,
    renderCell: ({ value }) => (
      <Typography
        variant="body2"
        sx={{ fontFamily: 'monospace', fontSize: 12 }}
        noWrap
      >
        {value || '—'}
      </Typography>
    ),
  },
  {
    field: 'startedAt',
    headerName: 'Started',
    minWidth: 120,
    flex: 0.6,
    valueFormatter: v => formatRelativeTime(v),
  },
  {
    field: 'actions',
    headerName: 'Actions',
    minWidth: 220,
    flex: 0.8,
    sortable: false,
    filterable: false,
    renderCell: ({ row }) => <JobActions jobId={row.id} status={row.status} />,
  },
]

// --- KPI roll-up -------------------------------------------------------------

function summarize(jobs) {
  let running = 0
  let paused = 0
  let failed = 0
  jobs.forEach(j => {
    const key = normalizeStatus(j.status)
    if (RUNNING_STATES.has(key)) running += 1
    else if (key === 'paused' || key === 'idle' || key === 'stopped') paused += 1
    else if (key === 'failed' || key === 'error' || key === 'down') failed += 1
  })
  return { total: jobs.length, running, paused, failed }
}

// --- page --------------------------------------------------------------------

export default function JobsPage() {
  usePageTitle('Jobs')

  const { data, isFetching, isError, refetch } = useGetJobsQuery(undefined, {
    pollingInterval: POLL_INTERVALS.FAST,
  })

  const rows = useMemo(() => data?.jobs ?? [], [data])
  const kpi = useMemo(() => summarize(rows), [rows])

  return (
    <>
      <PageHeader
        title="Spark jobs"
        subtitle="Streaming applications submitted to spark://spark-master:7077. Lifecycle routes through control-plane-api → Spark Master REST."
        actions={
          <Button
            size="small"
            variant="outlined"
            startIcon={<RefreshIcon />}
            onClick={() => refetch()}
            disabled={isFetching}
          >
            Refresh
          </Button>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 }, pb: 3 }}>
        {isError ? (
          <Box sx={{ mb: 2 }}>
            <SectionCard noPadding>
              <ErrorState />
            </SectionCard>
          </Box>
        ) : null}

        <Box
          sx={{
            display: 'grid',
            gap: 2,
            mb: 2,
            gridTemplateColumns: {
              xs: '1fr 1fr',
              md: 'repeat(4, 1fr)',
            },
          }}
        >
          <StatCard
            label="Total jobs"
            value={kpi.total}
            icon={<BoltIcon fontSize="inherit" />}
            color="primary"
            sub="submitted to Spark Master"
          />
          <StatCard
            label="Running"
            value={kpi.running}
            icon={<PlayCircleOutlineIcon fontSize="inherit" />}
            color="success"
          />
          <StatCard
            label="Paused / idle"
            value={kpi.paused}
            icon={<PauseCircleOutlineIcon fontSize="inherit" />}
            color="warning"
          />
          <StatCard
            label="Failed"
            value={kpi.failed}
            icon={<ErrorOutlineIcon fontSize="inherit" />}
            color="error"
          />
        </Box>

        <SectionCard
          title="Job history"
          subheader="Spark applications and their lifecycle state"
          noPadding
        >
          <DataTable
            columns={columns}
            rows={rows}
            loading={isFetching}
            height={560}
            initialPageSize={25}
            emptyTitle="No Spark jobs"
            emptyDetail="No streaming applications are currently registered with the Spark Master."
          />
        </SectionCard>
      </Box>
    </>
  )
}
