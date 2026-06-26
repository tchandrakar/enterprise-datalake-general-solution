// OrchestrationDialogs — the pluggable-palette dialogs (docs/04 §7.3):
//   AddComponentDialog   — instantiate a component from the BACKEND-served
//                          component-type catalog (replaces the hardcoded
//                          NODE_PALETTE). Renders the type's settingsSchema with
//                          the FIELD.TEXT/NUMBER/SELECT vocabulary.
//   TypeAuthoringDialog  — define a NEW component type (capability slots,
//                          settings fields, drilldown tabs) and POST it — no
//                          frontend edit. This is the "register a type once"
//                          seam that fixes the three-place lockstep.
//
// Design comes exclusively from components/ui; the orchestration vocab is local.

import PropTypes from 'prop-types'
import { useEffect, useMemo, useState } from 'react'

import {
  Box,
  Button,
  Checkbox,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  FormControlLabel,
  IconButton,
  Icon,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from '../../../components/ui'
import { FIELD } from '../nodeTypeConfig'

const slug = s =>
  (s || '')
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')

// ---------------------------------------------------------------------------
// Add component — pick a backend-served type, set id + label + settings.
// ---------------------------------------------------------------------------

export function AddComponentDialog({
  open,
  onClose,
  onAdd,
  componentTypes = [],
  existingIds = [],
  onAuthorType = undefined,
}) {
  const enabledTypes = useMemo(
    () => componentTypes.filter(t => t.enabled !== false),
    [componentTypes]
  )
  const [typeId, setTypeId] = useState('')
  const [label, setLabel] = useState('')
  const [id, setId] = useState('')
  const [idTouched, setIdTouched] = useState(false)
  const [values, setValues] = useState({})

  useEffect(() => {
    if (open) {
      const first = enabledTypes[0]?.id || ''
      setTypeId(first)
      setLabel('')
      setId('')
      setIdTouched(false)
      setValues({})
    }
  }, [open, enabledTypes])

  const selectedType = enabledTypes.find(t => t.id === typeId) || null
  const settingsSchema = selectedType?.settingsSchema || []

  const effectiveId = idTouched ? id : slug(label)
  const idTaken = existingIds.includes(effectiveId)
  const valid =
    !!selectedType && effectiveId.length > 0 && label.trim().length > 0 && !idTaken

  const submit = () => {
    if (!valid) return
    onAdd({
      typeId: selectedType.id,
      kind: selectedType.kind,
      layer: selectedType.defaultLayer,
      icon: selectedType.icon,
      id: effectiveId,
      label: label.trim(),
      meta: values,
    })
    onClose()
  }

  return (
    <Dialog open={open} onClose={onClose} maxWidth="xs" fullWidth>
      <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
        <Stack direction="row" alignItems="center" justifyContent="space-between">
          <span>Add component</span>
          {onAuthorType ? (
            <Button size="small" variant="text" onClick={onAuthorType}>
              New type…
            </Button>
          ) : null}
        </Stack>
      </DialogTitle>
      <DialogContent>
        {enabledTypes.length === 0 ? (
          <Typography sx={{ fontSize: 13, color: 'text.secondary', py: 2 }}>
            No component types registered yet. Use “New type…” to author one — it
            POSTs a component-type with no frontend change.
          </Typography>
        ) : (
          <Stack gap={1.5} sx={{ pt: 0.5 }}>
            <TextField
              select
              fullWidth
              size="small"
              label="Component type"
              value={typeId}
              onChange={e => setTypeId(e.target.value)}
              helperText="Served from the backend component-type catalog."
            >
              {enabledTypes.map(t => (
                <MenuItem key={t.id} value={t.id}>
                  {t.label} · {t.kind}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              fullWidth
              size="small"
              label="Label"
              value={label}
              onChange={e => setLabel(e.target.value)}
            />
            <TextField
              fullWidth
              size="small"
              label="Component id"
              value={effectiveId}
              onChange={e => {
                setIdTouched(true)
                setId(slug(e.target.value))
              }}
              error={idTaken}
              helperText={idTaken ? 'An id like this already exists' : 'Unique id'}
            />

            {/* Settings form rendered from the type's settingsSchema. */}
            {settingsSchema.length ? (
              <Box sx={{ pt: 0.5 }}>
                <Typography
                  sx={{ fontSize: 11, fontWeight: 700, color: 'text.secondary', mb: 0.75 }}
                >
                  Settings
                </Typography>
                <Stack gap={1.25}>
                  {settingsSchema.map(f => (
                    <SchemaField
                      key={f.key}
                      field={f}
                      value={values[f.key] ?? ''}
                      onChange={v => setValues(prev => ({ ...prev, [f.key]: v }))}
                    />
                  ))}
                </Stack>
              </Box>
            ) : null}
          </Stack>
        )}
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" onClick={submit} disabled={!valid}>
          Add component
        </Button>
      </DialogActions>
    </Dialog>
  )
}
AddComponentDialog.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  onAdd: PropTypes.func.isRequired,
  componentTypes: PropTypes.array,
  existingIds: PropTypes.array,
  onAuthorType: PropTypes.func,
}

/** A single settings field rendered from a FieldDescriptor (TEXT/NUMBER/SELECT). */
function SchemaField({ field, value, onChange }) {
  if (field.type === FIELD.SELECT) {
    return (
      <TextField
        select
        fullWidth
        size="small"
        label={field.label}
        value={value}
        onChange={e => onChange(e.target.value)}
        helperText={field.help}
      >
        {(field.options || []).map(opt => (
          <MenuItem key={opt.value} value={opt.value}>
            {opt.label}
          </MenuItem>
        ))}
      </TextField>
    )
  }
  return (
    <TextField
      fullWidth
      size="small"
      type={field.type === FIELD.NUMBER ? 'number' : 'text'}
      label={field.label}
      value={value}
      placeholder={field.placeholder}
      onChange={e => onChange(e.target.value)}
      helperText={field.help}
    />
  )
}
SchemaField.propTypes = {
  field: PropTypes.object.isRequired,
  value: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
  onChange: PropTypes.func.isRequired,
}

// ---------------------------------------------------------------------------
// Type authoring — define a brand-new component type and POST it.
// ---------------------------------------------------------------------------

const KIND_OPTIONS = [
  'source',
  'service',
  'topic',
  'spark_streaming',
  'spark_batch',
  'table',
  'query',
]

const FIELD_TYPE_OPTIONS = [
  { value: FIELD.TEXT, label: 'text' },
  { value: FIELD.NUMBER, label: 'number' },
  { value: FIELD.SELECT, label: 'select' },
]

export function TypeAuthoringDialog({ open, onClose, onSave }) {
  const [id, setId] = useState('')
  const [label, setLabel] = useState('')
  const [kind, setKind] = useState('service')
  const [defaultLayer, setDefaultLayer] = useState('')
  const [slots, setSlots] = useState({
    canEmit: false,
    canConsume: false,
    canRead: false,
    canWrite: false,
  })
  const [fields, setFields] = useState([])

  useEffect(() => {
    if (open) {
      setId('')
      setLabel('')
      setKind('service')
      setDefaultLayer('')
      setSlots({ canEmit: false, canConsume: false, canRead: false, canWrite: false })
      setFields([])
    }
  }, [open])

  const valid = slug(id).length > 0 && label.trim().length > 0

  const addField = () =>
    setFields(prev => [...prev, { key: '', label: '', type: FIELD.TEXT }])
  const updateField = (i, patch) =>
    setFields(prev => prev.map((f, idx) => (idx === i ? { ...f, ...patch } : f)))
  const removeField = i => setFields(prev => prev.filter((_, idx) => idx !== i))

  const submit = () => {
    if (!valid) return
    onSave({
      id: slug(id),
      kind,
      label: label.trim(),
      defaultLayer: defaultLayer.trim() || null,
      capabilitySlots: slots,
      settingsSchema: fields
        .filter(f => slug(f.key))
        .map(f => ({
          key: slug(f.key),
          label: f.label || f.key,
          type: f.type,
        })),
      drilldownTabs: ['overview', 'settings'],
      enabled: true,
    })
    onClose()
  }

  return (
    <Dialog open={open} onClose={onClose} maxWidth="sm" fullWidth>
      <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
        New component type
      </DialogTitle>
      <DialogContent>
        <Typography sx={{ fontSize: 12.5, color: 'text.secondary', mb: 1.5 }}>
          Registers a reusable template (capability slots + settings + tabs). One
          POST — the palette, validator slot-rules, and settings form all read it
          at runtime; no code change.
        </Typography>
        <Stack gap={1.5}>
          <Stack direction="row" gap={1.5}>
            <TextField
              size="small"
              label="Type id"
              value={id}
              onChange={e => setId(e.target.value)}
              sx={{ flex: 1 }}
              helperText="e.g. kafka_topic"
            />
            <TextField
              size="small"
              label="Label"
              value={label}
              onChange={e => setLabel(e.target.value)}
              sx={{ flex: 1 }}
            />
          </Stack>
          <Stack direction="row" gap={1.5}>
            <TextField
              select
              size="small"
              label="Kind"
              value={kind}
              onChange={e => setKind(e.target.value)}
              sx={{ flex: 1 }}
            >
              {KIND_OPTIONS.map(k => (
                <MenuItem key={k} value={k}>
                  {k}
                </MenuItem>
              ))}
            </TextField>
            <TextField
              size="small"
              label="Default layer (optional)"
              value={defaultLayer}
              onChange={e => setDefaultLayer(e.target.value)}
              sx={{ flex: 1 }}
            />
          </Stack>

          <Box>
            <Typography sx={{ fontSize: 11, fontWeight: 700, color: 'text.secondary', mb: 0.5 }}>
              Capability slots
            </Typography>
            <Stack direction="row" gap={1} flexWrap="wrap">
              {[
                ['canEmit', 'Can emit topics'],
                ['canConsume', 'Can consume topics'],
                ['canRead', 'Can read tables'],
                ['canWrite', 'Can write tables'],
              ].map(([key, lbl]) => (
                <FormControlLabel
                  key={key}
                  control={
                    <Checkbox
                      size="small"
                      checked={slots[key]}
                      onChange={e =>
                        setSlots(prev => ({ ...prev, [key]: e.target.checked }))
                      }
                    />
                  }
                  label={<Typography sx={{ fontSize: 12.5 }}>{lbl}</Typography>}
                />
              ))}
            </Stack>
          </Box>

          <Box>
            <Stack direction="row" alignItems="center" justifyContent="space-between" sx={{ mb: 0.5 }}>
              <Typography sx={{ fontSize: 11, fontWeight: 700, color: 'text.secondary' }}>
                Settings fields
              </Typography>
              <Button size="small" variant="text" onClick={addField}>
                Add field
              </Button>
            </Stack>
            <Stack gap={1}>
              {fields.length === 0 ? (
                <Typography sx={{ fontSize: 12, color: 'text.disabled' }}>
                  No settings fields — the type renders with just label/id.
                </Typography>
              ) : (
                fields.map((f, i) => (
                  // eslint-disable-next-line react/no-array-index-key
                  <Stack key={i} direction="row" gap={1} alignItems="center">
                    <TextField
                      size="small"
                      label="Key"
                      value={f.key}
                      onChange={e => updateField(i, { key: e.target.value })}
                      sx={{ flex: 1 }}
                    />
                    <TextField
                      size="small"
                      label="Label"
                      value={f.label}
                      onChange={e => updateField(i, { label: e.target.value })}
                      sx={{ flex: 1 }}
                    />
                    <TextField
                      select
                      size="small"
                      label="Type"
                      value={f.type}
                      onChange={e => updateField(i, { type: e.target.value })}
                      sx={{ width: 110 }}
                    >
                      {FIELD_TYPE_OPTIONS.map(opt => (
                        <MenuItem key={opt.value} value={opt.value}>
                          {opt.label}
                        </MenuItem>
                      ))}
                    </TextField>
                    <IconButton
                      size="small"
                      aria-label={`remove field ${i}`}
                      onClick={() => removeField(i)}
                    >
                      <Icon name="close" size={16} />
                    </IconButton>
                  </Stack>
                ))
              )}
            </Stack>
          </Box>
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" onClick={submit} disabled={!valid}>
          Create type
        </Button>
      </DialogActions>
    </Dialog>
  )
}
TypeAuthoringDialog.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  onSave: PropTypes.func.isRequired,
}
