// SourceTab — layer is LOCKED (shown, never edited). Multiselect upstream tables
// (bronze for silver, silver for gold); each selected table becomes a source.
// Marking one primary unmarks the others (backend requires exactly one). Rebuilt
// on plain @mui; behaviour unchanged from the original.

import PropTypes from 'prop-types'

import Autocomplete from '@mui/material/Autocomplete'
import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import Checkbox from '@mui/material/Checkbox'
import Chip from '@mui/material/Chip'
import FormControlLabel from '@mui/material/FormControlLabel'
import MenuItem from '@mui/material/MenuItem'
import Select from '@mui/material/Select'
import Stack from '@mui/material/Stack'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'

import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'

import { getLayerColor } from '../../components/ui'
import { useGetTableQuery } from '../../redux/services/pipelineApi'
import { JOIN_TYPES, SOURCE_LAYER } from './transformConstants'

const MONO =
  '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'

/**
 * One source row: alias / primary / (non-primary) join type + join expression,
 * plus a peek at the source table's columns (fetched live) for reference while
 * writing exprs. `table` is "<upstreamLayer>.<name>"; we split it to fetch.
 */
function SourceRow({ source, onChange, onMakePrimary }) {
  const [namespace, table] = (source.table || '').split('.')
  const { data } = useGetTableQuery(
    { namespace, table },
    { skip: !namespace || !table }
  )
  const cols = data?.columns || []

  return (
    <Card variant="outlined" sx={{ p: 1.5 }}>
      <Stack gap={1.25}>
        <Stack direction="row" alignItems="center" gap={1} flexWrap="wrap">
          <TableChartOutlinedIcon sx={{ fontSize: 16, color: 'text.secondary' }} />
          <Typography sx={{ fontWeight: 700, fontSize: 13, fontFamily: MONO }}>
            {source.table}
          </Typography>
          {source.primary ? (
            <Chip
              label="primary"
              size="small"
              color="primary"
              sx={{ height: 20, fontSize: 10.5 }}
            />
          ) : null}
        </Stack>

        <Stack direction="row" gap={1.5} flexWrap="wrap" alignItems="center">
          <TextField
            label="Alias"
            size="small"
            value={source.alias || ''}
            onChange={e => onChange({ ...source, alias: e.target.value })}
            sx={{ width: 140 }}
          />
          <FormControlLabel
            control={
              <Checkbox
                size="small"
                checked={!!source.primary}
                onChange={() => onMakePrimary(source)}
              />
            }
            label={<Typography sx={{ fontSize: 13 }}>Primary</Typography>}
          />
          {!source.primary ? (
            <Select
              size="small"
              value={source.joinType || 'left'}
              onChange={e => onChange({ ...source, joinType: e.target.value })}
              sx={{ width: 110 }}
            >
              {JOIN_TYPES.map(j => (
                <MenuItem key={j.value} value={j.value}>
                  {j.label}
                </MenuItem>
              ))}
            </Select>
          ) : null}
        </Stack>

        {!source.primary ? (
          <TextField
            label="Join expression"
            size="small"
            fullWidth
            placeholder={`${source.alias || 'b'}.id = a.id`}
            value={source.joinExpr || ''}
            onChange={e => onChange({ ...source, joinExpr: e.target.value })}
            InputProps={{ sx: { fontFamily: MONO, fontSize: 12.5 } }}
          />
        ) : null}

        {cols.length ? (
          <Box>
            <Typography
              sx={{
                fontSize: 10,
                fontWeight: 700,
                letterSpacing: '0.04em',
                textTransform: 'uppercase',
                color: 'text.secondary',
                mb: 0.5,
              }}
            >
              Columns ({cols.length})
            </Typography>
            {/* Reference dropdown of the source's columns (compact — not a chip
                wall). Picking one copies the qualified name for use in exprs. */}
            <Select
              size="small"
              fullWidth
              displayEmpty
              value=""
              onChange={e => {
                const ref = `${source.alias || namespace}.${e.target.value}`
                try {
                  navigator.clipboard?.writeText(ref)
                } catch {
                  /* clipboard unavailable — no-op */
                }
              }}
              renderValue={() => (
                <Typography sx={{ fontSize: 12.5, color: 'text.secondary' }}>
                  Browse {cols.length} column{cols.length === 1 ? '' : 's'} — pick
                  to copy name
                </Typography>
              )}
              MenuProps={{ PaperProps: { sx: { maxHeight: 340 } } }}
            >
              {cols.map(c => (
                <MenuItem key={c.name} value={c.name} dense sx={{ fontSize: 12 }}>
                  <Typography
                    component="span"
                    sx={{ fontFamily: MONO, fontSize: 12, fontWeight: 600 }}
                  >
                    {c.name}
                  </Typography>
                  <Typography
                    component="span"
                    sx={{ ml: 1, color: 'text.secondary', fontSize: 11 }}
                  >
                    {c.type}
                  </Typography>
                </MenuItem>
              ))}
            </Select>
          </Box>
        ) : null}
      </Stack>
    </Card>
  )
}
SourceRow.propTypes = {
  source: PropTypes.object.isRequired,
  onChange: PropTypes.func.isRequired,
  onMakePrimary: PropTypes.func.isRequired,
}

export default function SourceTab({
  layer,
  sources,
  availableTables,
  tablesLoading,
  onSourcesChange,
}) {
  const theme = useTheme()
  const upstream = SOURCE_LAYER[layer] || 'bronze'
  const layerColor = getLayerColor(theme, layer) || theme.palette.primary.main

  // Options are fully-qualified "<upstreamLayer>.<name>" strings.
  const options = (availableTables || []).map(t => `${t.namespace}.${t.name}`)
  const selected = sources.map(s => s.table)

  const onSelectChange = (_e, picked) => {
    // Build next sources preserving config for already-present tables.
    const existing = new Map(sources.map(s => [s.table, s]))
    const next = picked.map((table, idx) => {
      if (existing.has(table)) return existing.get(table)
      const name = table.split('.')[1] || table
      return {
        table,
        alias: name.slice(0, 1) + (idx + 1), // simple unique-ish default alias
        primary: false,
        joinType: 'left',
        joinExpr: '',
      }
    })
    // Ensure exactly one primary: keep current primary if still present, else first.
    if (next.length && !next.some(s => s.primary)) next[0].primary = true
    onSourcesChange(next)
  }

  const updateSource = updated =>
    onSourcesChange(sources.map(s => (s.table === updated.table ? updated : s)))

  const makePrimary = target =>
    onSourcesChange(
      sources.map(s => ({ ...s, primary: s.table === target.table }))
    )

  return (
    <Stack gap={2} sx={{ pt: 1 }}>
      <Stack direction="row" alignItems="center" gap={1} flexWrap="wrap">
        <Typography sx={{ fontSize: 13, color: 'text.secondary' }}>
          Target layer
        </Typography>
        <Chip
          label={layer}
          size="small"
          sx={{
            height: 22,
            fontSize: 11,
            fontWeight: 700,
            textTransform: 'uppercase',
            letterSpacing: '0.04em',
            color: layerColor,
            backgroundColor: alpha(layerColor, 0.14),
          }}
        />
        <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>
          reads from <strong>{upstream}</strong>
        </Typography>
      </Stack>

      <Autocomplete
        multiple
        options={options}
        value={selected}
        loading={tablesLoading}
        onChange={onSelectChange}
        renderInput={params => (
          <TextField
            {...params}
            label={`Upstream ${upstream} tables`}
            size="small"
            placeholder="Select source tables"
          />
        )}
      />

      {sources.length === 0 ? (
        <Typography sx={{ fontSize: 12.5, color: 'text.secondary' }}>
          No sources yet. Pick one or more {upstream} tables above.
        </Typography>
      ) : (
        <Stack gap={1.25}>
          {sources.map(s => (
            <SourceRow
              key={s.table}
              source={s}
              onChange={updateSource}
              onMakePrimary={makePrimary}
            />
          ))}
        </Stack>
      )}
    </Stack>
  )
}
SourceTab.propTypes = {
  layer: PropTypes.oneOf(['silver', 'gold']).isRequired,
  sources: PropTypes.array.isRequired,
  availableTables: PropTypes.array,
  tablesLoading: PropTypes.bool,
  onSourcesChange: PropTypes.func.isRequired,
}
