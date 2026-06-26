// RunHistoryPanel — run + run-step history for an orchestration (docs/04 §7.4),
// read from GET /api/v1/orchestrations/:id/runs. Each run expands to its
// per-component steps (the topological-order dispatch the runner registry drove),
// with state + Spark submissionId linking back to job_runs.
//
// Design from @mui directly + the shared components/mui StatusChip (this is a
// page-level surface, so it follows the components/mui convention like the rest
// of pages/*, not the components/ui design adapter).

import PropTypes from 'prop-types'
import { Fragment, useState } from 'react'

import Box from '@mui/material/Box'
import Collapse from '@mui/material/Collapse'
import IconButton from '@mui/material/IconButton'
import Stack from '@mui/material/Stack'
import Typography from '@mui/material/Typography'
import ExpandMoreIcon from '@mui/icons-material/ExpandMore'
import ChevronRightIcon from '@mui/icons-material/ChevronRight'

import { Empty, Loading, StatusChip } from '../../../components/mui'
import { formatRelativeTime } from '../../../utils/formatters'

const MONO = '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, monospace'

function StepRow({ step }) {
  return (
    <Stack
      direction="row"
      alignItems="center"
      gap={1}
      sx={{
        py: 0.5,
        pl: 4,
        pr: 1,
        borderBottom: t => `1px dashed ${t.palette.divider}`,
      }}
    >
      <Box
        sx={{
          width: 20,
          fontSize: 11,
          fontWeight: 700,
          color: 'text.secondary',
          textAlign: 'right',
        }}
      >
        {step.ordinal ?? '—'}
      </Box>
      <Typography sx={{ fontSize: 12.5, fontWeight: 600, flex: 1 }} noWrap>
        {step.componentId}
      </Typography>
      {step.submissionId ? (
        <Typography sx={{ fontSize: 11, fontFamily: MONO, color: 'text.secondary' }} noWrap>
          {step.submissionId}
        </Typography>
      ) : null}
      <StatusChip status={step.state} size="small" />
    </Stack>
  )
}
StepRow.propTypes = { step: PropTypes.object.isRequired }

function RunRow({ run }) {
  const [open, setOpen] = useState(false)
  const steps = run.steps || []
  return (
    <Box sx={{ borderBottom: t => `1px solid ${t.palette.divider}` }}>
      <Stack
        direction="row"
        alignItems="center"
        gap={1}
        sx={{ py: 0.75, px: 1, cursor: steps.length ? 'pointer' : 'default' }}
        onClick={() => steps.length && setOpen(o => !o)}
      >
        <IconButton size="small" disabled={!steps.length} sx={{ p: 0.25 }}>
          {open ? (
            <ExpandMoreIcon fontSize="small" />
          ) : (
            <ChevronRightIcon fontSize="small" />
          )}
        </IconButton>
        <Typography sx={{ fontSize: 12.5, fontWeight: 700, width: 64 }}>
          #{run.id}
        </Typography>
        <StatusChip status={run.state} size="small" />
        <Box sx={{ flex: 1 }} />
        <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
          {run.triggeredBy ? `by ${run.triggeredBy} · ` : ''}
          {formatRelativeTime(run.startedAt)}
        </Typography>
        <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
          {steps.length} step{steps.length === 1 ? '' : 's'}
        </Typography>
      </Stack>
      {run.error ? (
        <Typography sx={{ fontSize: 11.5, color: 'error.main', px: 5, pb: 0.5 }}>
          {run.error}
        </Typography>
      ) : null}
      <Collapse in={open} unmountOnExit>
        <Box sx={{ pb: 0.5 }}>
          {steps.map(s => (
            <StepRow key={s.id ?? `${s.componentId}-${s.ordinal}`} step={s} />
          ))}
        </Box>
      </Collapse>
    </Box>
  )
}
RunRow.propTypes = { run: PropTypes.object.isRequired }

export default function RunHistoryPanel({ runs = [], loading = false }) {
  if (loading && runs.length === 0) {
    return <Loading variant="skeleton" rows={4} rowHeight={36} />
  }
  if (runs.length === 0) {
    return (
      <Empty
        title="No runs yet"
        detail="Run this orchestration to start its components in dependency order and track them here."
      />
    )
  }
  return (
    <Box>
      {runs.map(r => (
        <Fragment key={r.id}>
          <RunRow run={r} />
        </Fragment>
      ))}
    </Box>
  )
}

RunHistoryPanel.propTypes = {
  runs: PropTypes.array,
  loading: PropTypes.bool,
}
