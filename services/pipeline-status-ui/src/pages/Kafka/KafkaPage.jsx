// Kafka page — topics list + a message-peek panel.
//
// Rebuilt on plain @mui + the shared `components/mui` layer. Reuses the existing
// kafka RTK Query hooks unchanged (getKafkaTopics / peekTopic / getTopicLag +
// replayIngest). The peek panel renders each envelope's offset / key / value
// with the value pretty-printed as multi-line JSON (never "[object Object]").

import { useMemo, useState } from 'react'

import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import Grid from '@mui/material/Grid'
import Stack from '@mui/material/Stack'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'
import ContentCopyOutlinedIcon from '@mui/icons-material/ContentCopyOutlined'
import ForumOutlinedIcon from '@mui/icons-material/ForumOutlined'
import LayersOutlinedIcon from '@mui/icons-material/LayersOutlined'
import ReplayIcon from '@mui/icons-material/Replay'
import TopicOutlinedIcon from '@mui/icons-material/TopicOutlined'
import VisibilityOutlinedIcon from '@mui/icons-material/VisibilityOutlined'

import {
  DataTable,
  Empty,
  ErrorState,
  Loading,
  PageHeader,
  SectionCard,
  StatCard,
  StatusChip,
} from '../../components/mui'
import {
  useGetKafkaTopicsQuery,
  useGetTopicLagQuery,
  usePeekTopicQuery,
  useReplayIngestMutation,
  POLL_INTERVALS,
} from '../../redux/services/pipelineApi'
import { formatNumber, formatRelativeTime } from '../../utils/formatters'
import showToast from '../../utils/showToast'
import usePageTitle from '../../hooks/usePageTitle'

const PEEK_LIMIT = 25

const MONO_FONT =
  'ui-monospace, SFMono-Regular, "Roboto Mono", Menlo, Consolas, monospace'

/** Pretty-print a Kafka value envelope (object → indented JSON, string passthrough). */
function prettyValue(value) {
  if (value === null || value === undefined) return ''
  if (typeof value === 'string') {
    // The payload may itself be a JSON string — re-indent it when it parses.
    try {
      return JSON.stringify(JSON.parse(value), null, 2)
    } catch {
      return value
    }
  }
  try {
    return JSON.stringify(value, null, 2)
  } catch {
    return String(value)
  }
}

function MonoBlock({ children, maxHeight = 320 }) {
  const theme = useTheme()
  return (
    <Box
      component="pre"
      sx={{
        m: 0,
        p: 1.5,
        borderRadius: 1.5,
        backgroundColor:
          theme.palette.mode === 'dark'
            ? alpha(theme.palette.common.black, 0.35)
            : alpha(theme.palette.common.black, 0.04),
        border: `1px solid ${theme.palette.divider}`,
        fontFamily: MONO_FONT,
        fontSize: 12,
        lineHeight: 1.5,
        color: 'text.primary',
        overflowX: 'auto',
        overflowY: 'auto',
        maxHeight,
        whiteSpace: 'pre',
      }}
    >
      {children}
    </Box>
  )
}

MonoBlock.propTypes = {
  children: PropTypes.node,
  maxHeight: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
}

/** A single peeked message envelope: offset/partition/key/timestamp meta + value. */
function MessageEnvelope({ msg, index }) {
  const value = prettyValue(msg.value)
  const key =
    msg.key == null || msg.key === '' ? '∅ (null key)' : String(msg.key)
  return (
    <Box
      sx={{
        p: 1.75,
        borderRadius: 2,
        border: theme => `1px solid ${theme.palette.divider}`,
        backgroundColor: 'background.paper',
      }}
    >
      <Stack
        direction="row"
        alignItems="center"
        flexWrap="wrap"
        gap={1}
        sx={{ mb: 1 }}
      >
        <Chip
          size="small"
          variant="outlined"
          label={`#${index + 1}`}
          sx={{ fontWeight: 700, fontVariantNumeric: 'tabular-nums' }}
        />
        <Chip
          size="small"
          color="primary"
          variant="outlined"
          label={`offset ${formatNumber(msg.offset)}`}
          sx={{ fontVariantNumeric: 'tabular-nums' }}
        />
        <Chip
          size="small"
          variant="outlined"
          label={`partition ${msg.partition ?? '—'}`}
        />
        <Box sx={{ flex: 1 }} />
        {msg.timestamp ? (
          <Tooltip title={new Date(msg.timestamp).toLocaleString()}>
            <Typography variant="caption" color="text.secondary">
              {formatRelativeTime(msg.timestamp)}
            </Typography>
          </Tooltip>
        ) : null}
      </Stack>

      <Stack
        direction={{ xs: 'column', sm: 'row' }}
        gap={0.5}
        sx={{ mb: 1 }}
        alignItems={{ sm: 'baseline' }}
      >
        <Typography
          variant="overline"
          color="text.secondary"
          sx={{ minWidth: 36 }}
        >
          Key
        </Typography>
        <Typography
          variant="body2"
          sx={{
            fontFamily: MONO_FONT,
            wordBreak: 'break-all',
            color: msg.key == null ? 'text.disabled' : 'text.primary',
          }}
        >
          {key}
        </Typography>
      </Stack>

      <Typography variant="overline" color="text.secondary">
        Value
      </Typography>
      {value ? (
        <MonoBlock maxHeight={260}>{value}</MonoBlock>
      ) : (
        <Typography variant="body2" color="text.disabled" sx={{ pl: 0.5 }}>
          ∅ empty payload
        </Typography>
      )}

      {msg.headers && Object.keys(msg.headers).length ? (
        <Stack direction="row" flexWrap="wrap" gap={0.75} sx={{ mt: 1.25 }}>
          {Object.entries(msg.headers).map(([hk, hv]) => (
            <Chip
              key={hk}
              size="small"
              label={`${hk}: ${hv}`}
              sx={{ fontSize: 11, height: 22 }}
            />
          ))}
        </Stack>
      ) : null}
    </Box>
  )
}

MessageEnvelope.propTypes = {
  msg: PropTypes.shape({
    partition: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
    offset: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
    timestamp: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
    key: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
    value: PropTypes.any,
    headers: PropTypes.object,
  }).isRequired,
  index: PropTypes.number.isRequired,
}

function LagSummary({ topic }) {
  const { data: lag, isFetching } = useGetTopicLagQuery(
    { topic },
    { skip: !topic, pollingInterval: POLL_INTERVALS.FAST }
  )

  if (!topic) return null
  if (isFetching && !lag) {
    return <Loading variant="skeleton" rows={2} rowHeight={28} />
  }
  if (!lag || !lag.groups?.length) {
    return (
      <Typography variant="body2" color="text.secondary">
        No active consumer groups on this topic.
      </Typography>
    )
  }

  return (
    <Stack gap={1.25}>
      <Stack direction="row" alignItems="center" gap={1}>
        <Typography variant="body2" color="text.secondary">
          Total lag
        </Typography>
        <Typography
          variant="subtitle2"
          sx={{ fontVariantNumeric: 'tabular-nums' }}
        >
          {formatNumber(lag.totalLag)}
        </Typography>
      </Stack>
      {lag.groups.map(g => (
        <Stack
          key={g.groupId}
          direction="row"
          alignItems="center"
          flexWrap="wrap"
          gap={1}
        >
          <Typography
            variant="body2"
            sx={{ fontFamily: MONO_FONT, fontWeight: 600 }}
          >
            {g.groupId}
          </Typography>
          {g.state ? <StatusChip status={g.state} size="small" /> : null}
          <Box sx={{ flex: 1 }} />
          <Chip
            size="small"
            variant="outlined"
            label={`lag ${formatNumber(g.totalLag)}`}
            sx={{ fontVariantNumeric: 'tabular-nums' }}
          />
        </Stack>
      ))}
    </Stack>
  )
}

LagSummary.propTypes = {
  topic: PropTypes.string,
}

export default function KafkaPage() {
  usePageTitle('Kafka')
  const theme = useTheme()
  const [topic, setTopic] = useState(null)

  const { data, isFetching, isError } = useGetKafkaTopicsQuery(undefined, {
    pollingInterval: POLL_INTERVALS.FAST,
  })
  const { data: peek, isFetching: peeking } = usePeekTopicQuery(
    { topic, limit: PEEK_LIMIT },
    { skip: !topic, pollingInterval: POLL_INTERVALS.FAST }
  )
  const [replay, { isLoading: replaying }] = useReplayIngestMutation()

  const topics = useMemo(() => data?.topics || [], [data])
  const rows = useMemo(() => topics.map(t => ({ id: t.name, ...t })), [topics])

  const totalMessages = useMemo(
    () => topics.reduce((sum, t) => sum + (t.messageCount || 0), 0),
    [topics]
  )
  const selected = useMemo(
    () => topics.find(t => t.name === topic) || null,
    [topics, topic]
  )
  const messages = peek?.messages || []

  const columns = useMemo(
    () => [
      {
        field: 'name',
        headerName: 'Topic',
        minWidth: 240,
        flex: 1.4,
        renderCell: ({ value }) => (
          <Typography
            variant="body2"
            sx={{
              fontFamily: MONO_FONT,
              fontWeight: 600,
              color: value === topic ? 'primary.main' : 'text.primary',
            }}
          >
            {value}
          </Typography>
        ),
      },
      {
        field: 'partitions',
        headerName: 'Partitions',
        minWidth: 100,
        flex: 0.4,
        type: 'number',
        valueFormatter: v => formatNumber(v),
      },
      {
        field: 'replicationFactor',
        headerName: 'Replicas',
        minWidth: 90,
        flex: 0.35,
        type: 'number',
        valueFormatter: v => formatNumber(v),
      },
      {
        field: 'messageCount',
        headerName: 'Messages',
        minWidth: 120,
        flex: 0.6,
        type: 'number',
        valueFormatter: v => formatNumber(v),
      },
      {
        field: 'latestOffset',
        headerName: 'Latest offset',
        minWidth: 120,
        flex: 0.6,
        type: 'number',
        valueFormatter: v => formatNumber(v),
      },
      {
        field: 'actions',
        headerName: '',
        minWidth: 110,
        flex: 0.4,
        sortable: false,
        filterable: false,
        align: 'right',
        headerAlign: 'right',
        renderCell: ({ row }) => (
          <Button
            size="small"
            variant={row.name === topic ? 'contained' : 'outlined'}
            startIcon={<VisibilityOutlinedIcon sx={{ fontSize: 16 }} />}
            onClick={e => {
              e.stopPropagation()
              setTopic(row.name)
            }}
          >
            Peek
          </Button>
        ),
      },
    ],
    [topic]
  )

  const onReplay = async () => {
    try {
      await replay({
        datasetId: 'nppes',
        datasetVersion: 'manual',
        s3Path: 's3a://landing/incoming/nppes/',
        ingestMode: 'full_snapshot',
      }).unwrap()
      showToast({ type: 'success', message: 'Replay requested for NPPES.' })
    } catch {
      // request interceptor already surfaced the error toast
    }
  }

  const onCopyValue = async () => {
    try {
      await navigator.clipboard.writeText(
        JSON.stringify(
          messages.map(m => m.value),
          null,
          2
        )
      )
      showToast({
        type: 'success',
        message: 'Copied peeked values to clipboard.',
      })
    } catch {
      showToast({ type: 'error', message: 'Clipboard unavailable.' })
    }
  }

  return (
    <Box sx={{ pb: 4 }}>
      <PageHeader
        title="Kafka topics"
        subtitle="Pointer-message envelopes — inspect the most recent ingest.events.* records."
        actions={
          <Button
            variant="contained"
            size="small"
            disabled={replaying}
            startIcon={<ReplayIcon sx={{ fontSize: 16 }} />}
            onClick={onReplay}
          >
            {replaying ? 'Requesting…' : 'Replay NPPES'}
          </Button>
        }
      />

      <Box sx={{ px: { xs: 2, md: 3 } }}>
        {isError ? (
          <Box sx={{ mb: 2 }}>
            <ErrorState detail="Could not reach the Kafka inspector. This view recovers automatically when the control-plane API is back." />
          </Box>
        ) : null}

        <Grid container spacing={2} sx={{ mb: 2 }}>
          <Grid item xs={12} sm={6} md={3}>
            <StatCard
              label="Topics"
              value={formatNumber(topics.length)}
              icon={<TopicOutlinedIcon />}
              color="primary"
              sub="discovered"
            />
          </Grid>
          <Grid item xs={12} sm={6} md={3}>
            <StatCard
              label="Total messages"
              value={formatNumber(totalMessages)}
              icon={<ForumOutlinedIcon />}
              color="info"
              sub="across all topics"
            />
          </Grid>
          <Grid item xs={12} sm={6} md={3}>
            <StatCard
              label="Selected partitions"
              value={selected ? formatNumber(selected.partitions) : '—'}
              icon={<LayersOutlinedIcon />}
              color="secondary"
              sub={selected ? selected.name : 'no topic selected'}
            />
          </Grid>
          <Grid item xs={12} sm={6} md={3}>
            <StatCard
              label="Latest offset"
              value={selected ? formatNumber(selected.latestOffset) : '—'}
              icon={<VisibilityOutlinedIcon />}
              color="success"
              sub={
                selected
                  ? `${formatNumber(selected.messageCount)} messages`
                  : '—'
              }
            />
          </Grid>
        </Grid>

        <Grid container spacing={2} alignItems="stretch">
          <Grid item xs={12} lg={7}>
            <SectionCard
              title="Topics"
              icon={<TopicOutlinedIcon fontSize="small" />}
              subheader="Click a row to peek its latest envelopes"
              noPadding
            >
              <DataTable
                columns={columns}
                rows={rows}
                loading={isFetching}
                height={460}
                onRowClick={params => setTopic(params.row.name)}
                emptyTitle="No topics"
                emptyDetail="No Kafka topics were reported by the broker yet."
              />
            </SectionCard>
          </Grid>

          <Grid item xs={12} lg={5}>
            <SectionCard
              title={selected ? selected.name : 'Message peek'}
              icon={<VisibilityOutlinedIcon fontSize="small" />}
              subheader={
                selected
                  ? `Latest ${messages.length} of ${formatNumber(
                      selected.messageCount
                    )} messages`
                  : 'Pick a topic to inspect its envelopes'
              }
              actions={
                topic ? (
                  <Tooltip title="Copy peeked values as JSON">
                    <span>
                      <Button
                        size="small"
                        variant="outlined"
                        disabled={!messages.length}
                        startIcon={
                          <ContentCopyOutlinedIcon sx={{ fontSize: 15 }} />
                        }
                        onClick={onCopyValue}
                      >
                        Copy
                      </Button>
                    </span>
                  </Tooltip>
                ) : null
              }
              contentSx={{
                maxHeight: 520,
                overflowY: 'auto',
                backgroundColor: alpha(theme.palette.text.primary, 0.015),
              }}
            >
              {!topic ? (
                <Empty
                  title="No topic selected"
                  detail="Pick a topic from the list to inspect the most recent message envelopes."
                  icon={<ForumOutlinedIcon fontSize="inherit" />}
                />
              ) : peeking && !messages.length ? (
                <Loading variant="skeleton" rows={4} rowHeight={84} />
              ) : !messages.length ? (
                <Empty
                  title="No messages"
                  detail="This topic has no messages to peek yet."
                />
              ) : (
                <Stack gap={1.5}>
                  {messages.map((m, i) => (
                    <MessageEnvelope
                      key={`${m.partition}-${m.offset}-${i}`}
                      msg={m}
                      index={i}
                    />
                  ))}
                </Stack>
              )}
            </SectionCard>
          </Grid>
        </Grid>

        {topic ? (
          <Box sx={{ mt: 2 }}>
            <SectionCard
              title="Consumer lag"
              icon={<LayersOutlinedIcon fontSize="small" />}
              subheader={selected ? selected.name : undefined}
            >
              <LagSummary topic={topic} />
            </SectionCard>
          </Box>
        ) : null}
      </Box>
    </Box>
  )
}
