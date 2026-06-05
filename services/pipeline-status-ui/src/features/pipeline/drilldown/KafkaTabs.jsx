// KafkaTabs — Config / Consumer lag / Peek messages for a kafka_topic node.
// Wired to the existing /kafka/topics/{topic}[, /lag, /peek] endpoints. The
// topic name comes from the node's `topic` metadata.

import PropTypes from 'prop-types'

import {
  Box,
  DataGrid,
  EmptyState,
  Stack,
  Typography,
} from '../../../components/ui'
import {
  useGetTopicQuery,
  useGetTopicLagQuery,
  usePeekTopicQuery,
  POLL_INTERVALS,
} from '../../../redux/services/pipelineApi'
import {
  formatJson,
  formatNumber,
  formatRelativeTime,
} from '../../../utils/formatters'

function Row({ k, v }) {
  return (
    <Stack direction="row" justifyContent="space-between">
      <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>{k}</Typography>
      <Typography sx={{ fontSize: 12, fontWeight: 600 }}>{v}</Typography>
    </Stack>
  )
}
Row.propTypes = { k: PropTypes.string, v: PropTypes.node }

export function KafkaConfigTab({ topic = '' }) {
  const { data, isFetching } = useGetTopicQuery({ topic }, { skip: !topic })
  if (!topic) return <EmptyState title="No topic" />
  if (!data && isFetching) return <EmptyState title="Loading…" />
  if (!data) return <EmptyState title="Topic not found" detail={topic} />
  return (
    <Stack gap={0.75} sx={{ py: 0.5 }}>
      <Row k="Topic" v={data.name} />
      <Row k="Partitions" v={formatNumber(data.partitions)} />
      <Row k="Replication factor" v={formatNumber(data.replicationFactor)} />
      <Row k="Messages" v={formatNumber(data.messageCount)} />
      <Row k="Earliest offset" v={formatNumber(data.earliestOffset)} />
      <Row k="Latest offset" v={formatNumber(data.latestOffset)} />
    </Stack>
  )
}
KafkaConfigTab.propTypes = { topic: PropTypes.string }

const lagColumns = [
  { field: 'groupId', headerName: 'Consumer group', minWidth: 200, flex: 1.4 },
  {
    field: 'state',
    headerName: 'State',
    minWidth: 110,
    flex: 0.6,
  },
  {
    field: 'totalLag',
    headerName: 'Total lag',
    minWidth: 120,
    flex: 0.7,
    valueFormatter: v => formatNumber(v),
  },
]

export function KafkaLagTab({ topic = '', open = true }) {
  const { data, isFetching } = useGetTopicLagQuery(
    { topic },
    { pollingInterval: open ? POLL_INTERVALS.FAST : 0, skip: !topic }
  )
  if (!topic) return <EmptyState title="No topic" />
  const groups = data?.groups || []
  return (
    <Stack gap={1} sx={{ py: 0.5 }}>
      <Typography sx={{ fontSize: 12.5 }}>
        Total lag:{' '}
        <Box component="span" sx={{ fontWeight: 700 }}>
          {formatNumber(data?.totalLag)}
        </Box>
      </Typography>
      {groups.length === 0 && !isFetching ? (
        <EmptyState
          title="No consumer groups"
          detail="No groups are currently committing offsets on this topic."
        />
      ) : (
        <DataGrid
          columns={lagColumns}
          rows={groups}
          getRowId={r => r.groupId}
          loading={isFetching}
          height={380}
        />
      )}
    </Stack>
  )
}
KafkaLagTab.propTypes = { topic: PropTypes.string, open: PropTypes.bool }

const peekColumns = [
  { field: 'partition', headerName: 'Part', minWidth: 70, flex: 0.3 },
  { field: 'offset', headerName: 'Offset', minWidth: 100, flex: 0.5 },
  {
    field: 'timestamp',
    headerName: 'When',
    minWidth: 120,
    flex: 0.6,
    valueFormatter: v => formatRelativeTime(v),
  },
  {
    field: 'key',
    headerName: 'Key',
    minWidth: 140,
    flex: 0.8,
    valueFormatter: v => formatJson(v),
  },
  {
    field: 'value',
    headerName: 'Value',
    minWidth: 260,
    flex: 2,
    valueFormatter: v => formatJson(v),
    renderCell: params => {
      const text = formatJson(params?.value)
      return (
        <Box
          component="span"
          title={text}
          sx={{
            fontFamily: 'monospace',
            fontSize: 11.5,
            whiteSpace: 'nowrap',
            overflow: 'hidden',
            textOverflow: 'ellipsis',
          }}
        >
          {text}
        </Box>
      )
    },
  },
]

export function KafkaPeekTab({ topic = '' }) {
  const { data, isFetching } = usePeekTopicQuery(
    { topic, limit: 25 },
    { skip: !topic }
  )
  if (!topic) return <EmptyState title="No topic" />
  const rows = (data?.messages || []).map((m, i) => ({ __id: i, ...m }))
  if (!isFetching && rows.length === 0) {
    return <EmptyState title="No messages" detail="The topic tail is empty." />
  }
  return (
    <DataGrid
      columns={peekColumns}
      rows={rows}
      getRowId={r => r.__id}
      loading={isFetching}
      height={420}
    />
  )
}
KafkaPeekTab.propTypes = { topic: PropTypes.string }
