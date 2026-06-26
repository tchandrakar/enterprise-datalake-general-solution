// CapabilitiesPanel — the read-mostly "Capabilities" drilldown (docs/04 §7.5).
// Shows a component's emits / consumes / reads / writes so operators see WHY
// each derived edge exists — killing the historic edge-vs-meta.consumes drift.
// In edit mode it also lets the operator drop a registered channel onto a
// capability slot (the no-raw-edge compose path), and remove a declared identity.
//
// Design from components/ui only.

import PropTypes from 'prop-types'
import { useMemo, useState } from 'react'

import {
  Box,
  Button,
  Chip,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from '../../../components/ui'
import { capabilityOf, tableIdentity } from './ports'

const MONO = '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, monospace'

function Slot({ title, color, items, emptyHint, onRemove, removable }) {
  return (
    <Box>
      <Typography
        sx={{
          fontSize: 11,
          fontWeight: 800,
          letterSpacing: '0.04em',
          textTransform: 'uppercase',
          color,
          mb: 0.5,
        }}
      >
        {title}
      </Typography>
      {items.length === 0 ? (
        <Typography sx={{ fontSize: 12, color: 'text.disabled' }}>
          {emptyHint}
        </Typography>
      ) : (
        <Stack direction="row" gap={0.75} flexWrap="wrap">
          {items.map(id => (
            <Chip
              key={id}
              label={id}
              size="small"
              onDelete={removable ? () => onRemove(id) : undefined}
              sx={{ height: 24, fontSize: 11.5, fontFamily: MONO }}
            />
          ))}
        </Stack>
      )}
    </Box>
  )
}
Slot.propTypes = {
  title: PropTypes.string.isRequired,
  color: PropTypes.string,
  items: PropTypes.array.isRequired,
  emptyHint: PropTypes.string,
  onRemove: PropTypes.func,
  removable: PropTypes.bool,
}

export default function CapabilitiesPanel({
  component,
  channels = [],
  editable = false,
  onAddCapability = undefined,
  onRemoveCapability = undefined,
}) {
  const cap = useMemo(() => capabilityOf(component), [component])

  const topicChannels = channels.filter(c => c.channelType === 'KAFKA_TOPIC')
  const tableChannels = channels.filter(c => c.channelType === 'ICEBERG_TABLE')

  const reads = cap.readsTables.map(tableIdentity)
  const writes = cap.writesTables.map(tableIdentity)
  const consumes = [
    ...cap.consumesTopics.literal,
    ...(cap.consumesTopics.pattern ? [`${cap.consumesTopics.pattern} (pattern)`] : []),
  ]

  const remove = (field, id) =>
    onRemoveCapability && onRemoveCapability(field, id)

  return (
    <Stack gap={1.75} sx={{ py: 0.5 }}>
      <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
        The capability quad is the authoritative source of truth — every edge in
        the graph is DERIVED from these four fields. Edit a capability to reshape
        the DAG.
      </Typography>

      <Slot
        title="Emits topics (OUT · Kafka)"
        color="warning.main"
        items={cap.emitsTopics}
        emptyHint="Empty → no Kafka-out port → cannot sit behind any topic."
        removable={editable}
        onRemove={id => remove('emitsTopics', id)}
      />
      <Slot
        title="Consumes topics (IN · Kafka)"
        color="warning.main"
        items={consumes}
        emptyHint="Empty → no Kafka-in port → no topic can feed it."
        removable={editable}
        onRemove={id => remove('consumesLiteral', id)}
      />
      <Slot
        title="Reads tables (IN · Iceberg)"
        color="info.main"
        items={reads}
        emptyHint="No table reads declared."
        removable={editable}
        onRemove={id => remove('readsTables', id)}
      />
      <Slot
        title="Writes tables (OUT · Iceberg)"
        color="info.main"
        items={writes}
        emptyHint="No table writes declared."
        removable={editable}
        onRemove={id => remove('writesTables', id)}
      />

      {editable && onAddCapability ? (
        <ChannelAdder
          topicChannels={topicChannels}
          tableChannels={tableChannels}
          onAdd={onAddCapability}
        />
      ) : null}
    </Stack>
  )
}
CapabilitiesPanel.propTypes = {
  component: PropTypes.object,
  channels: PropTypes.array,
  editable: PropTypes.bool,
  onAddCapability: PropTypes.func,
  onRemoveCapability: PropTypes.func,
}

const ROLE_OPTIONS = [
  { value: 'emits', label: 'emits (topic)', kind: 'KAFKA_TOPIC' },
  { value: 'consumes', label: 'consumes (topic)', kind: 'KAFKA_TOPIC' },
  { value: 'reads', label: 'reads (table)', kind: 'ICEBERG_TABLE' },
  { value: 'writes', label: 'writes (table)', kind: 'ICEBERG_TABLE' },
]

function ChannelAdder({ topicChannels, tableChannels, onAdd }) {
  const [role, setRole] = useState('reads')
  const [channelId, setChannelId] = useState('')

  const roleSpec = ROLE_OPTIONS.find(r => r.value === role)
  const channels =
    roleSpec?.kind === 'KAFKA_TOPIC' ? topicChannels : tableChannels

  const submit = () => {
    const ch = channels.find(c => c.id === channelId)
    if (!ch) return
    onAdd(ch, role)
    setChannelId('')
  }

  return (
    <Box sx={{ pt: 0.5, borderTop: t => `1px solid ${t.palette.divider}` }}>
      <Typography sx={{ fontSize: 11, fontWeight: 700, color: 'text.secondary', my: 1 }}>
        Add capability (links this component to a registered channel)
      </Typography>
      <Stack direction="row" gap={1} alignItems="center" flexWrap="wrap">
        <TextField
          select
          size="small"
          label="Role"
          value={role}
          onChange={e => {
            setRole(e.target.value)
            setChannelId('')
          }}
          sx={{ width: 170 }}
        >
          {ROLE_OPTIONS.map(r => (
            <MenuItem key={r.value} value={r.value}>
              {r.label}
            </MenuItem>
          ))}
        </TextField>
        <TextField
          select
          size="small"
          label="Channel"
          value={channelId}
          onChange={e => setChannelId(e.target.value)}
          sx={{ minWidth: 200, flex: 1 }}
          helperText={channels.length ? undefined : 'No channels of this kind registered.'}
        >
          {channels.map(c => (
            <MenuItem key={c.id} value={c.id}>
              {c.channelType === 'KAFKA_TOPIC'
                ? c.topicName
                : `${c.namespace}.${c.tableName}`}
            </MenuItem>
          ))}
        </TextField>
        <Button size="small" variant="contained" onClick={submit} disabled={!channelId}>
          Add
        </Button>
      </Stack>
    </Box>
  )
}
ChannelAdder.propTypes = {
  topicChannels: PropTypes.array.isRequired,
  tableChannels: PropTypes.array.isRequired,
  onAdd: PropTypes.func.isRequired,
}
