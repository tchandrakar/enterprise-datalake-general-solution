// ComponentDrilldownDrawer — opens when a component (or channel) node on the
// orchestration canvas is clicked. Hosts the Capabilities tab (read-mostly view
// of emits/consumes/reads/writes — docs/04 §7.5) plus a type-driven Settings
// tab. Channel nodes show a compact read-only summary instead.
//
// Design from components/ui only.

import PropTypes from 'prop-types'
import { useMemo } from 'react'

import {
  Box,
  Icon,
  SideDrawer,
  StatusPill,
  Stack,
  Tabbed,
  TextField,
  Typography,
} from '../../../components/ui'
import { FIELD } from '../nodeTypeConfig'
import CapabilitiesPanel from './CapabilitiesPanel'

function ChannelSummary({ node }) {
  const data = node?.data || {}
  const rows = [
    ['Kind', data.kind === 'topic' ? 'Kafka topic' : 'Iceberg table'],
    ['Topic', data.topic],
    ['Namespace', data.namespace],
    ['Table', data.table],
  ].filter(([, v]) => v)
  return (
    <Stack gap={0.75} sx={{ py: 0.5 }}>
      <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>
        Channels are derived endpoints — register them under Channels; edges to
        and from them come from component capabilities.
      </Typography>
      {rows.map(([k, v]) => (
        <Stack key={k} direction="row" justifyContent="space-between">
          <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>{k}</Typography>
          <Typography sx={{ fontSize: 12, fontWeight: 600, fontFamily: 'monospace' }}>
            {v}
          </Typography>
        </Stack>
      ))}
    </Stack>
  )
}
ChannelSummary.propTypes = { node: PropTypes.object }

function SettingsView({ node, settingsSchema = [], editable, onChangeMeta }) {
  const meta = node?.data?.meta || {}
  if (!settingsSchema.length) {
    return (
      <Typography sx={{ fontSize: 12.5, color: 'text.secondary', py: 1 }}>
        This component type declares no settings fields.
      </Typography>
    )
  }
  return (
    <Stack gap={1.25} sx={{ py: 0.5 }}>
      {settingsSchema.map(f => (
        <Box key={f.key}>
          {f.type === FIELD.SELECT ? (
            <TextField
              select
              fullWidth
              size="small"
              label={f.label}
              value={meta[f.key] ?? ''}
              disabled={!editable}
              onChange={e => onChangeMeta && onChangeMeta(f.key, e.target.value)}
              SelectProps={{ native: true }}
              helperText={f.help}
            >
              <option value="" />
              {(f.options || []).map(opt => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </TextField>
          ) : (
            <TextField
              fullWidth
              size="small"
              type={f.type === FIELD.NUMBER ? 'number' : 'text'}
              label={f.label}
              value={meta[f.key] ?? ''}
              placeholder={f.placeholder}
              disabled={!editable}
              onChange={e => onChangeMeta && onChangeMeta(f.key, e.target.value)}
              helperText={f.help}
            />
          )}
        </Box>
      ))}
    </Stack>
  )
}
SettingsView.propTypes = {
  node: PropTypes.object,
  settingsSchema: PropTypes.array,
  editable: PropTypes.bool,
  onChangeMeta: PropTypes.func,
}

export default function ComponentDrilldownDrawer({
  open,
  onClose,
  node = null,
  componentType = null,
  channels = [],
  component = null,
  editable = false,
  onAddCapability = undefined,
  onRemoveCapability = undefined,
  onChangeMeta = undefined,
}) {
  const isChannel = !!node?.data?.channel
  const nodeId = node?.id || ''

  const tabs = useMemo(() => {
    if (isChannel) {
      return [
        {
          value: 'summary',
          label: 'Channel',
          render: <ChannelSummary node={node} />,
        },
      ]
    }
    return [
      {
        value: 'capabilities',
        label: 'Capabilities',
        render: (
          <CapabilitiesPanel
            component={component || node?.data}
            channels={channels}
            editable={editable}
            onAddCapability={onAddCapability}
            onRemoveCapability={onRemoveCapability}
          />
        ),
      },
      {
        value: 'settings',
        label: 'Settings',
        render: (
          <SettingsView
            node={node}
            settingsSchema={componentType?.settingsSchema || []}
            editable={editable}
            onChangeMeta={onChangeMeta}
          />
        ),
      },
    ]
  }, [
    isChannel,
    node,
    component,
    channels,
    editable,
    onAddCapability,
    onRemoveCapability,
    componentType,
    onChangeMeta,
  ])

  const title = node ? (
    <Stack direction="row" alignItems="center" gap={1}>
      <Icon name={node?.data?.icon || (isChannel ? 'topic' : 'service')} size={18} />
      <Typography sx={{ fontWeight: 700, fontSize: 14 }}>
        {node?.data?.label || node?.id}
      </Typography>
      {node?.data?.status ? (
        <StatusPill status={node.data.status} size="small" />
      ) : null}
    </Stack>
  ) : (
    'Component'
  )

  return (
    <SideDrawer open={open} onClose={onClose} width={640} title={title}>
      <Tabbed key={nodeId} tabs={tabs} defaultValue={tabs[0]?.value} />
    </SideDrawer>
  )
}

ComponentDrilldownDrawer.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  node: PropTypes.shape({ id: PropTypes.string, data: PropTypes.object }),
  componentType: PropTypes.object,
  channels: PropTypes.array,
  component: PropTypes.object,
  editable: PropTypes.bool,
  onAddCapability: PropTypes.func,
  onRemoveCapability: PropTypes.func,
  onChangeMeta: PropTypes.func,
}
