// JobControlTab — Start / Stop / Restart a node's Spark job via the existing
// /jobs/{id}/{action} endpoints (useJobActionMutation). The job id comes from
// the node's `jobId`; nodes without one (e.g. a freshly added spark node) show
// a hint instead of dead buttons.

import PropTypes from 'prop-types'
import { useState } from 'react'

import {
  Button,
  EmptyState,
  Icon,
  Stack,
  StatusPill,
  Typography,
} from '../../../components/ui'
import { useJobActionMutation } from '../../../redux/services/pipelineApi'
import showToast from '../../../utils/showToast'

const ACTIONS = [
  { action: 'start', label: 'Start', icon: 'start', variant: 'contained' },
  { action: 'stop', label: 'Stop', icon: 'stop', variant: 'outlined', color: 'error' },
  { action: 'restart', label: 'Restart', icon: 'refresh', variant: 'outlined' },
]

export function JobControlTab({ node }) {
  const jobId = node?.data?.jobId
  const status = node?.data?.status
  const [jobAction, { isLoading }] = useJobActionMutation()
  const [pending, setPending] = useState(null)

  if (!jobId) {
    return (
      <EmptyState
        title="No controllable job"
        detail="This node is not bound to a registered Spark job, so it can't be started or stopped."
      />
    )
  }

  const run = async action => {
    setPending(action)
    try {
      const res = await jobAction({ jobId, action }).unwrap()
      const result = res?.result || res?.state || 'ok'
      showToast({
        type: 'success',
        message: `${action} → ${result} (${jobId})`,
      })
    } catch {
      showToast({ type: 'error', message: `Failed to ${action} ${jobId}` })
    } finally {
      setPending(null)
    }
  }

  return (
    <Stack gap={1.5} sx={{ py: 0.5 }}>
      <Stack direction="row" alignItems="center" gap={1}>
        <Typography sx={{ fontSize: 12.5, color: 'text.secondary' }}>
          Job
        </Typography>
        <Typography
          sx={{ fontSize: 12.5, fontWeight: 700, fontFamily: 'Roboto Mono, monospace' }}
        >
          {jobId}
        </Typography>
        <StatusPill status={status} size="small" />
      </Stack>

      <Stack direction="row" gap={1} sx={{ flexWrap: 'wrap' }}>
        {ACTIONS.map(a => (
          <Button
            key={a.action}
            size="small"
            variant={a.variant}
            color={a.color}
            startIcon={<Icon name={a.icon} size={16} />}
            onClick={() => run(a.action)}
            disabled={isLoading}
          >
            {pending === a.action ? `${a.label}…` : a.label}
          </Button>
        ))}
      </Stack>

      <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
        Start submits via the Spark master REST API; Stop kills the tracked
        submission; Restart does both. State updates on the next status poll.
      </Typography>
    </Stack>
  )
}

JobControlTab.propTypes = { node: PropTypes.object }

export default JobControlTab
