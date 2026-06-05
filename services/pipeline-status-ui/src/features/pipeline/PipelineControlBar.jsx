// "Customize DAG" control bar — layout/view controls + edit-mode toolbar.
//
// Presentational: all state lives in PipelinePage; this surface emits callbacks.
// Layout/view controls (left) persist to localStorage; the edit toolbar (right)
// drives the server-persisted topology overlay. Design only from components/ui.

import PropTypes from 'prop-types'

import {
  Box,
  Button,
  Checkbox,
  Chip,
  Divider,
  FormControlLabel,
  Icon,
  Stack,
  ToggleButton,
  ToggleButtonGroup,
  Tooltip,
  Typography,
} from '../../components/ui'
import { LAYER_GROUPS } from './topologyOverlay'

// Status filter vocabulary exposed to the operator (normalized token keys).
const STATUS_FILTERS = [
  { key: 'running', label: 'Running' },
  { key: 'idle', label: 'Idle' },
  { key: 'lagging', label: 'Lagging' },
  { key: 'error', label: 'Error' },
  { key: 'paused', label: 'Paused' },
]

function BarGroup({ label, children }) {
  return (
    <Stack direction="row" alignItems="center" gap={0.75}>
      {label ? (
        <Typography
          sx={{
            fontSize: 10.5,
            fontWeight: 700,
            textTransform: 'uppercase',
            letterSpacing: '0.05em',
            color: 'text.secondary',
          }}
        >
          {label}
        </Typography>
      ) : null}
      {children}
    </Stack>
  )
}
BarGroup.propTypes = { label: PropTypes.string, children: PropTypes.node }

export default function PipelineControlBar({
  rankdir,
  onRankdirChange,
  onAutoLayout,
  onFitView,
  hiddenLayers,
  onToggleLayer,
  statusFilter,
  onToggleStatus,
  onSaveView,
  onManageViews,
  savedViewCount,
  editMode,
  onToggleEditMode,
  onAddNode,
  onSave,
  onReset,
  dirty,
  saving,
}) {
  return (
    <Box
      sx={{
        backgroundColor: 'background.paper',
        border: t => `1px solid ${t.palette.divider}`,
        borderRadius: 1.5,
        px: 1.5,
        py: 1,
        mb: 1.5,
      }}
    >
      <Stack
        direction="row"
        alignItems="center"
        gap={1.5}
        sx={{ flexWrap: 'wrap', rowGap: 1 }}
      >
        {/* Layout direction */}
        <BarGroup label="Layout">
          <ToggleButtonGroup
            value={rankdir}
            exclusive
            size="small"
            onChange={(_e, val) => val && onRankdirChange(val)}
          >
            <ToggleButton value="LR" sx={{ px: 1.25 }}>
              <Tooltip title="Left → Right">
                <span>L→R</span>
              </Tooltip>
            </ToggleButton>
            <ToggleButton value="TB" sx={{ px: 1.25 }}>
              <Tooltip title="Top → Bottom">
                <span>T→B</span>
              </Tooltip>
            </ToggleButton>
          </ToggleButtonGroup>
        </BarGroup>

        <Button
          size="small"
          variant="outlined"
          startIcon={<Icon name="refresh" size={16} />}
          onClick={onAutoLayout}
        >
          Auto-layout
        </Button>
        <Button size="small" variant="outlined" onClick={onFitView}>
          Fit view
        </Button>

        <Divider orientation="vertical" flexItem sx={{ my: 0.5 }} />

        {/* Layer visibility */}
        <BarGroup label="Layers">
          <Stack direction="row" sx={{ flexWrap: 'wrap' }}>
            {LAYER_GROUPS.map(g => (
              <FormControlLabel
                key={g.key}
                sx={{ mr: 1, '& .MuiFormControlLabel-label': { fontSize: 12 } }}
                control={
                  <Checkbox
                    size="small"
                    checked={!hiddenLayers.includes(g.key)}
                    onChange={() => onToggleLayer(g.key)}
                    sx={{ py: 0.25 }}
                  />
                }
                label={g.label}
              />
            ))}
          </Stack>
        </BarGroup>

        <Divider orientation="vertical" flexItem sx={{ my: 0.5 }} />

        {/* Status filter */}
        <BarGroup label="Status">
          <Stack direction="row" gap={0.5} sx={{ flexWrap: 'wrap' }}>
            {STATUS_FILTERS.map(s => {
              const active = statusFilter.includes(s.key)
              return (
                <Chip
                  key={s.key}
                  label={s.label}
                  size="small"
                  variant={active ? 'filled' : 'outlined'}
                  color={active ? 'primary' : 'default'}
                  onClick={() => onToggleStatus(s.key)}
                  sx={{ height: 24, fontSize: 11.5 }}
                />
              )
            })}
          </Stack>
        </BarGroup>

        <Box sx={{ flex: 1 }} />

        {/* Saved views */}
        <BarGroup>
          <Button size="small" variant="text" onClick={onSaveView}>
            Save view
          </Button>
          <Button size="small" variant="text" onClick={onManageViews}>
            Views{savedViewCount ? ` (${savedViewCount})` : ''}
          </Button>
        </BarGroup>

        <Divider orientation="vertical" flexItem sx={{ my: 0.5 }} />

        {/* Edit mode toggle */}
        <FormControlLabel
          sx={{ mr: 0, '& .MuiFormControlLabel-label': { fontSize: 12.5 } }}
          control={
            <Checkbox
              size="small"
              checked={editMode}
              onChange={onToggleEditMode}
            />
          }
          label="Edit mode"
        />
      </Stack>

      {/* Edit toolbar — only visible in edit mode */}
      {editMode ? (
        <>
          <Divider sx={{ my: 1 }} />
          <Stack
            direction="row"
            alignItems="center"
            gap={1}
            sx={{ flexWrap: 'wrap', rowGap: 1 }}
          >
            <Button
              size="small"
              variant="contained"
              startIcon={<Icon name="commit" size={16} />}
              onClick={onAddNode}
            >
              Add node
            </Button>
            <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
              Drag handles to connect · use a node’s gear for settings, × to
              delete · click “+” on an edge to insert a node in between
            </Typography>

            <Box sx={{ flex: 1 }} />

            {dirty ? (
              <Chip
                label="Unsaved changes"
                size="small"
                color="warning"
                variant="outlined"
                sx={{ height: 24, fontSize: 11.5 }}
              />
            ) : null}
            <Button
              size="small"
              variant="contained"
              onClick={onSave}
              disabled={!dirty || saving}
            >
              {saving ? 'Saving…' : 'Save topology'}
            </Button>
            <Button
              size="small"
              variant="outlined"
              color="error"
              onClick={onReset}
              disabled={saving}
            >
              Reset to default
            </Button>
          </Stack>
        </>
      ) : null}
    </Box>
  )
}

PipelineControlBar.propTypes = {
  rankdir: PropTypes.oneOf(['LR', 'TB']).isRequired,
  onRankdirChange: PropTypes.func.isRequired,
  onAutoLayout: PropTypes.func.isRequired,
  onFitView: PropTypes.func.isRequired,
  hiddenLayers: PropTypes.array.isRequired,
  onToggleLayer: PropTypes.func.isRequired,
  statusFilter: PropTypes.array.isRequired,
  onToggleStatus: PropTypes.func.isRequired,
  onSaveView: PropTypes.func.isRequired,
  onManageViews: PropTypes.func.isRequired,
  savedViewCount: PropTypes.number.isRequired,
  editMode: PropTypes.bool.isRequired,
  onToggleEditMode: PropTypes.func.isRequired,
  onAddNode: PropTypes.func.isRequired,
  onSave: PropTypes.func.isRequired,
  onReset: PropTypes.func.isRequired,
  dirty: PropTypes.bool.isRequired,
  saving: PropTypes.bool.isRequired,
}
