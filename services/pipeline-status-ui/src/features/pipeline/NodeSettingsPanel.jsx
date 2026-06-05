// NodeSettingsPanel — renders a node's editable settings form from its
// nodeTypeConfig `settingsFields`, then persists the values to the overlay
// node's `meta`. Used both as the drilldown "Settings" tab and inside the
// standalone NodeSettingsDialog. Design only from components/ui.

import PropTypes from 'prop-types'
import { useEffect, useMemo, useState } from 'react'

import {
  Box,
  Button,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from '../../components/ui'
import { FIELD, configForNode } from './nodeTypeConfig'

/** Build the initial form state from the node's current meta + field defaults. */
function initialValues(fields, meta) {
  const out = {}
  fields.forEach(f => {
    const cur = meta ? meta[f.key] : undefined
    out[f.key] = cur === undefined || cur === null ? '' : String(cur)
  })
  return out
}

/** Coerce a field's string input back to the right JS type for persistence. */
function coerce(field, raw) {
  const v = typeof raw === 'string' ? raw.trim() : raw
  if (v === '' || v === undefined || v === null) return undefined
  if (field.type === FIELD.NUMBER) {
    const n = Number(v)
    return Number.isFinite(n) ? n : undefined
  }
  return v
}

export default function NodeSettingsPanel({
  node,
  editable = true,
  onSave = undefined,
  onRename = undefined,
}) {
  const config = useMemo(() => configForNode(node), [node])
  const fields = config.settingsFields || []
  const meta = node?.data?.meta || node?.meta || {}
  const initialLabel = node?.data?.label || node?.id || ''

  const [values, setValues] = useState(() => initialValues(fields, meta))
  const [label, setLabel] = useState(initialLabel)
  const [dirty, setDirty] = useState(false)

  // Re-seed when the node changes (id is the identity for this panel).
  const nodeId = node?.id
  useEffect(() => {
    setValues(initialValues(fields, meta))
    setLabel(initialLabel)
    setDirty(false)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [nodeId])

  const setField = (key, val) => {
    setValues(prev => ({ ...prev, [key]: val }))
    setDirty(true)
  }

  const submit = () => {
    if (!nodeId) return
    // Persist a label change (rename) and the meta in one Apply.
    const trimmed = label.trim()
    if (onRename && trimmed && trimmed !== initialLabel) {
      onRename(nodeId, trimmed)
    }
    if (onSave) {
      const nextMeta = {}
      fields.forEach(f => {
        const c = coerce(f, values[f.key])
        if (c !== undefined) nextMeta[f.key] = c
      })
      onSave(nodeId, nextMeta)
    }
    setDirty(false)
  }

  const reset = () => {
    setValues(initialValues(fields, meta))
    setLabel(initialLabel)
    setDirty(false)
  }

  return (
    <Stack gap={1.5} sx={{ py: 0.5 }}>
      <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
        {config.label} settings · persisted to this node in the saved topology
        overlay.
      </Typography>

      {/* Label / rename — available for every node type. */}
      <TextField
        fullWidth
        size="small"
        label="Label"
        value={label}
        onChange={e => {
          setLabel(e.target.value)
          setDirty(true)
        }}
        disabled={!editable || !onRename}
        helperText="Display name in the DAG."
      />

      {fields.map(f => (
        <Box key={f.key}>
          {f.type === FIELD.SELECT ? (
            <TextField
              select
              fullWidth
              size="small"
              label={f.label}
              value={values[f.key] ?? ''}
              onChange={e => setField(f.key, e.target.value)}
              disabled={!editable}
              helperText={f.help}
            >
              {(f.options || []).map(opt => (
                <MenuItem key={opt.value} value={opt.value}>
                  {opt.label}
                </MenuItem>
              ))}
            </TextField>
          ) : (
            <TextField
              fullWidth
              size="small"
              type={f.type === FIELD.NUMBER ? 'number' : 'text'}
              label={f.label}
              value={values[f.key] ?? ''}
              placeholder={f.placeholder}
              onChange={e => setField(f.key, e.target.value)}
              disabled={!editable}
              helperText={f.help}
            />
          )}
        </Box>
      ))}

      {editable ? (
        <Stack direction="row" gap={1} justifyContent="flex-end" sx={{ pt: 0.5 }}>
          <Button size="small" variant="text" onClick={reset} disabled={!dirty}>
            Revert
          </Button>
          <Button
            size="small"
            variant="contained"
            onClick={submit}
            disabled={!dirty}
          >
            Apply settings
          </Button>
        </Stack>
      ) : (
        <Typography sx={{ fontSize: 11, color: 'text.secondary' }}>
          Turn on Edit mode to change these settings.
        </Typography>
      )}
    </Stack>
  )
}

NodeSettingsPanel.propTypes = {
  node: PropTypes.shape({
    id: PropTypes.string,
    data: PropTypes.object,
    meta: PropTypes.object,
  }),
  editable: PropTypes.bool,
  onSave: PropTypes.func,
  onRename: PropTypes.func,
}
