// "Customize DAG" dialogs — Save view, Manage saved views, Add node, Rename node.
// Design comes exclusively from components/ui; the editor vocabulary (palette)
// comes from the local topologyOverlay helper. No @mui/* / @xyflow imports here.

import PropTypes from 'prop-types'
import { useEffect, useMemo, useState } from 'react'

import {
  Box,
  Button,
  Dialog,
  DialogActions,
  DialogContent,
  DialogTitle,
  IconButton,
  Icon,
  MenuItem,
  Stack,
  TextField,
  Typography,
} from '../../components/ui'
import { NODE_PALETTE } from './topologyOverlay'

// ---------------------------------------------------------------------------
// Save current layout + filters as a named view.
// ---------------------------------------------------------------------------

export function SaveViewDialog({ open, onClose, onSave }) {
  const [name, setName] = useState('')

  useEffect(() => {
    if (open) setName('')
  }, [open])

  const submit = () => {
    const trimmed = name.trim()
    if (!trimmed) return
    onSave(trimmed)
    onClose()
  }

  return (
    <Dialog open={open} onClose={onClose} maxWidth="xs" fullWidth>
      <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
        Save view
      </DialogTitle>
      <DialogContent>
        <Typography sx={{ fontSize: 12.5, color: 'text.secondary', mb: 1.5 }}>
          Captures the current node positions, layout direction, and filters.
          Saved per browser.
        </Typography>
        <TextField
          fullWidth
          size="small"
          label="View name"
          value={name}
          onChange={e => setName(e.target.value)}
          onKeyDown={e => e.key === 'Enter' && submit()}
        />
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" onClick={submit} disabled={!name.trim()}>
          Save
        </Button>
      </DialogActions>
    </Dialog>
  )
}
SaveViewDialog.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  onSave: PropTypes.func.isRequired,
}

// ---------------------------------------------------------------------------
// Manage saved views — list, apply, delete.
// ---------------------------------------------------------------------------

export function ManageViewsDialog({ open, onClose, views, onApply, onDelete }) {
  return (
    <Dialog open={open} onClose={onClose} maxWidth="xs" fullWidth>
      <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
        Saved views
      </DialogTitle>
      <DialogContent>
        {views.length === 0 ? (
          <Typography sx={{ fontSize: 13, color: 'text.secondary', py: 2 }}>
            No saved views yet. Use “Save view” to capture the current layout
            and filters.
          </Typography>
        ) : (
          <Stack gap={0.5} sx={{ py: 0.5 }}>
            {views.map(v => (
              <Stack
                key={v.id}
                direction="row"
                alignItems="center"
                justifyContent="space-between"
                sx={{
                  px: 1,
                  py: 0.75,
                  borderRadius: 1,
                  border: t => `1px solid ${t.palette.divider}`,
                }}
              >
                <Box sx={{ minWidth: 0 }}>
                  <Typography sx={{ fontSize: 13, fontWeight: 600 }} noWrap>
                    {v.name}
                  </Typography>
                  <Typography
                    sx={{ fontSize: 11, color: 'text.secondary' }}
                    noWrap
                  >
                    {Object.keys(v.positions || {}).length} positioned ·{' '}
                    {v.prefs?.rankdir === 'TB' ? 'Top→Bottom' : 'Left→Right'}
                  </Typography>
                </Box>
                <Stack direction="row" gap={0.5}>
                  <Button
                    size="small"
                    variant="outlined"
                    onClick={() => {
                      onApply(v.id)
                      onClose()
                    }}
                  >
                    Apply
                  </Button>
                  <IconButton
                    size="small"
                    aria-label={`delete ${v.name}`}
                    onClick={() => onDelete(v.id)}
                  >
                    <Icon name="close" size={16} />
                  </IconButton>
                </Stack>
              </Stack>
            ))}
          </Stack>
        )}
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Close</Button>
      </DialogActions>
    </Dialog>
  )
}
ManageViewsDialog.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  views: PropTypes.array.isRequired,
  onApply: PropTypes.func.isRequired,
  onDelete: PropTypes.func.isRequired,
}

// ---------------------------------------------------------------------------
// Add node — pick a palette type, set id + label.
// ---------------------------------------------------------------------------

const slug = s =>
  (s || '')
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')

export function AddNodeDialog({
  open,
  onClose,
  onAdd,
  existingIds,
  edgeContext = null,
}) {
  const [paletteKey, setPaletteKey] = useState(NODE_PALETTE[0].key)
  const [label, setLabel] = useState('')
  const [id, setId] = useState('')
  const [idTouched, setIdTouched] = useState(false)

  useEffect(() => {
    if (open) {
      setPaletteKey(NODE_PALETTE[0].key)
      setLabel('')
      setId('')
      setIdTouched(false)
    }
  }, [open])

  // Auto-suggest an id from the label until the user edits the id directly.
  const effectiveId = idTouched ? id : slug(label)
  const idTaken = existingIds.includes(effectiveId)
  const valid = effectiveId.length > 0 && label.trim().length > 0 && !idTaken

  const submit = () => {
    if (!valid) return
    // When invoked from an edge "+", pass the edge so the caller splices it.
    onAdd({ paletteKey, id: effectiveId, label: label.trim(), edgeContext })
    onClose()
  }

  const inserting = !!edgeContext

  return (
    <Dialog open={open} onClose={onClose} maxWidth="xs" fullWidth>
      <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
        {inserting ? 'Insert node on edge' : 'Add node'}
      </DialogTitle>
      <DialogContent>
        {inserting ? (
          <Typography sx={{ fontSize: 12, color: 'text.secondary', mb: 1.5 }}>
            Splices this node into the selected edge:{' '}
            <Box component="span" sx={{ fontFamily: 'monospace' }}>
              {edgeContext.source} → {edgeContext.target}
            </Box>{' '}
            becomes {edgeContext.source} → new → {edgeContext.target}.
          </Typography>
        ) : null}
        <Stack gap={1.5} sx={{ pt: 0.5 }}>
          <TextField
            select
            fullWidth
            size="small"
            label="Type"
            value={paletteKey}
            onChange={e => setPaletteKey(e.target.value)}
          >
            {NODE_PALETTE.map(p => (
              <MenuItem key={p.key} value={p.key}>
                {p.label}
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
            label="Node id"
            value={effectiveId}
            onChange={e => {
              setIdTouched(true)
              setId(slug(e.target.value))
            }}
            error={idTaken}
            helperText={
              idTaken
                ? 'A node with this id already exists'
                : 'Unique identifier'
            }
          />
        </Stack>
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" onClick={submit} disabled={!valid}>
          {inserting ? 'Insert node' : 'Add node'}
        </Button>
      </DialogActions>
    </Dialog>
  )
}
AddNodeDialog.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  onAdd: PropTypes.func.isRequired,
  existingIds: PropTypes.array.isRequired,
  edgeContext: PropTypes.shape({
    id: PropTypes.string,
    source: PropTypes.string,
    target: PropTypes.string,
  }),
}

// ---------------------------------------------------------------------------
// Rename node label.
// ---------------------------------------------------------------------------

export function RenameNodeDialog({ open, onClose, node, onRename }) {
  const initial = useMemo(() => node?.label || node?.id || '', [node])
  const [label, setLabel] = useState(initial)

  useEffect(() => {
    if (open) setLabel(initial)
  }, [open, initial])

  const submit = () => {
    const trimmed = label.trim()
    if (!trimmed || !node) return
    onRename(node.id, trimmed)
    onClose()
  }

  return (
    <Dialog open={open} onClose={onClose} maxWidth="xs" fullWidth>
      <DialogTitle sx={{ fontSize: 16, fontWeight: 700 }}>
        Rename node
      </DialogTitle>
      <DialogContent>
        <Typography sx={{ fontSize: 12, color: 'text.secondary', mb: 1.5 }}>
          {node?.id}
        </Typography>
        <TextField
          fullWidth
          size="small"
          label="Label"
          value={label}
          onChange={e => setLabel(e.target.value)}
          onKeyDown={e => e.key === 'Enter' && submit()}
        />
      </DialogContent>
      <DialogActions>
        <Button onClick={onClose}>Cancel</Button>
        <Button variant="contained" onClick={submit} disabled={!label.trim()}>
          Rename
        </Button>
      </DialogActions>
    </Dialog>
  )
}
RenameNodeDialog.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  node: PropTypes.shape({ id: PropTypes.string, label: PropTypes.string }),
  onRename: PropTypes.func.isRequired,
}
