// LogsTab — live-tail of a node's job logs. Polls GET /pipeline/nodes/{id}/logs
// (~3s) while the tab is open, renders monospace, auto-scrolls to the newest
// line, and lets the operator pick the tail size. Degrades gracefully: the
// endpoint returns 200 with a `note` when the container isn't running.

import PropTypes from 'prop-types'
import { useEffect, useMemo, useRef, useState } from 'react'

import {
  Box,
  Button,
  Chip,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from '../../../components/ui'
import {
  useGetNodeLogsQuery,
  POLL_INTERVALS,
} from '../../../redux/services/pipelineApi'

const TAIL_OPTIONS = [100, 200, 500, 1000, 2000]

export function LogsTab({ nodeId, open = true }) {
  const [tail, setTail] = useState(200)
  const [autoScroll, setAutoScroll] = useState(true)
  const scrollRef = useRef(null)

  const { data, isFetching, isError, refetch } = useGetNodeLogsQuery(
    { nodeId, tail },
    {
      // Poll only while the drawer/tab is mounted+open.
      pollingInterval: open ? POLL_INTERVALS.LOGS : 0,
      skip: !nodeId,
    }
  )

  const lines = useMemo(() => data?.lines || [], [data])
  const note = data?.note

  // Auto-scroll to the bottom whenever new lines arrive (if enabled).
  useEffect(() => {
    if (!autoScroll || !scrollRef.current) return
    scrollRef.current.scrollTop = scrollRef.current.scrollHeight
  }, [lines, autoScroll])

  return (
    <Stack gap={1} sx={{ py: 0.5 }}>
      <Stack
        direction="row"
        alignItems="center"
        gap={1}
        sx={{ flexWrap: 'wrap' }}
      >
        <TextField
          select
          size="small"
          label="Tail"
          value={tail}
          onChange={e => setTail(Number(e.target.value))}
          sx={{ width: 110 }}
        >
          {TAIL_OPTIONS.map(n => (
            <MenuItem key={n} value={n}>
              {n} lines
            </MenuItem>
          ))}
        </TextField>

        <Chip
          label={autoScroll ? 'Auto-scroll on' : 'Auto-scroll off'}
          size="small"
          variant={autoScroll ? 'filled' : 'outlined'}
          color={autoScroll ? 'primary' : 'default'}
          onClick={() => setAutoScroll(v => !v)}
          sx={{ height: 24, fontSize: 11.5 }}
        />

        <Box sx={{ flex: 1 }} />

        <Typography sx={{ fontSize: 11, color: 'text.secondary' }}>
          {isFetching ? 'refreshing…' : `live · every ${POLL_INTERVALS.LOGS / 1000}s`}
          {data?.source ? ` · ${data.source}` : ''}
        </Typography>
        <Button size="small" variant="text" onClick={refetch}>
          Refresh
        </Button>
      </Stack>

      {note ? (
        <Typography
          sx={{
            fontSize: 11.5,
            color: 'warning.main',
            border: t => `1px solid ${t.palette.divider}`,
            borderRadius: 1,
            px: 1,
            py: 0.5,
          }}
        >
          {note}
        </Typography>
      ) : null}

      <Box
        ref={scrollRef}
        sx={{
          height: 420,
          overflowY: 'auto',
          backgroundColor: '#0e1726',
          color: '#d6e2f5',
          borderRadius: 1,
          border: t => `1px solid ${t.palette.divider}`,
          p: 1.25,
          fontFamily: 'Roboto Mono, ui-monospace, SFMono-Regular, monospace',
          fontSize: 11.5,
          lineHeight: 1.55,
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-word',
        }}
      >
        {lines.length === 0 ? (
          <Typography
            sx={{ color: '#7c8aa5', fontSize: 12, fontFamily: 'inherit' }}
          >
            {isError
              ? 'Could not reach the control-plane API.'
              : isFetching
                ? 'Loading logs…'
                : note
                  ? '(no log lines)'
                  : 'No log output.'}
          </Typography>
        ) : (
          lines.map((ln, i) => (
            // eslint-disable-next-line react/no-array-index-key
            <Box key={i} component="div">
              {ln || ' '}
            </Box>
          ))
        )}
      </Box>
    </Stack>
  )
}

LogsTab.propTypes = {
  nodeId: PropTypes.string.isRequired,
  open: PropTypes.bool,
}

export default LogsTab
