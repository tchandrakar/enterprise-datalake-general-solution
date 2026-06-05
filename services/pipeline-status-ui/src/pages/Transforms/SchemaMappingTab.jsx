// SchemaMappingTab — the target-column editor, re-skinned on plain @mui + the
// shared `src/components/mui` page components. The EditableDataGrid backs the
// column list (Name / Type / Nullable / Aggregate edited inline) and the per-row
// SqlEditor (schema-aware autocomplete) binds the per-column SQL expression — both
// are kept from the design layer because they carry real capabilities (inline
// commit pipeline + CodeMirror catalog completion) we must preserve. Grain,
// merge-keys, and write-mode controls underneath are plain @mui.
//
// Rows carry a stable `_rid` (the grid id) separate from the user-editable
// `name`, so renaming a column never loses row identity or selection.

import PropTypes from 'prop-types'

import Autocomplete from '@mui/material/Autocomplete'
import Box from '@mui/material/Box'
import Button from '@mui/material/Button'
import Chip from '@mui/material/Chip'
import MenuItem from '@mui/material/MenuItem'
import Select from '@mui/material/Select'
import Stack from '@mui/material/Stack'
import TextField from '@mui/material/TextField'
import Typography from '@mui/material/Typography'
import { alpha } from '@mui/material/styles'

import CheckCircleOutlineIcon from '@mui/icons-material/CheckCircleOutline'
import RefreshOutlinedIcon from '@mui/icons-material/RefreshOutlined'
import WarningAmberOutlinedIcon from '@mui/icons-material/WarningAmberOutlined'

import { EditableDataGrid, SqlEditor } from '../../components/ui'
import { useGetQuerySchemaQuery } from '../../redux/services/pipelineApi'
import { AGG_OPTIONS, COLUMN_TYPES, WRITE_MODES } from './transformConstants'

const MONO =
  '"Roboto Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace'

export default function SchemaMappingTab({
  columns,
  grain,
  mergeKeys,
  writeMode,
  activeRid,
  coverage,
  onResyncSourceColumns,
  onColumnsChange,
  onGrainChange,
  onMergeKeysChange,
  onWriteModeChange,
  onActiveRidChange,
  onAddColumn,
}) {
  const { data: schemaData } = useGetQuerySchemaQuery()
  const editorSchema = schemaData?.namespace

  const columnNames = columns.map(c => c.name).filter(Boolean)
  const active = columns.find(c => c._rid === activeRid) || null

  const cov = coverage || { total: 0, covered: 0, missing: [] }
  const fullyCovered = cov.total > 0 && cov.missing.length === 0

  const gridColumns = [
    { field: 'name', headerName: 'Name', minWidth: 160, flex: 1, editable: true },
    {
      field: 'type',
      headerName: 'Type',
      minWidth: 150,
      flex: 0.9,
      editable: true,
      type: 'singleSelect',
      valueOptions: COLUMN_TYPES,
    },
    {
      field: 'nullable',
      headerName: 'Nullable',
      minWidth: 100,
      flex: 0.5,
      editable: true,
      type: 'boolean',
    },
    {
      field: 'agg',
      headerName: 'Aggregate',
      minWidth: 140,
      flex: 0.8,
      editable: true,
      type: 'singleSelect',
      valueOptions: AGG_OPTIONS,
      // store '' in the cell; serialize '' -> null on save (see TransformBuilder)
      valueParser: v => v,
    },
    {
      field: 'expr',
      headerName: 'Expression',
      minWidth: 220,
      flex: 1.4,
      sortable: false,
      renderCell: ({ value }) => (
        <Typography
          sx={{
            fontFamily: MONO,
            fontSize: 11.5,
            color: value ? 'text.primary' : 'text.disabled',
            whiteSpace: 'nowrap',
            overflow: 'hidden',
            textOverflow: 'ellipsis',
          }}
        >
          {value || 'click row → edit below'}
        </Typography>
      ),
    },
  ]

  const setActiveExpr = expr => {
    if (!active) return
    onColumnsChange(
      columns.map(c => (c._rid === active._rid ? { ...c, expr } : c))
    )
  }

  return (
    <Stack gap={2} sx={{ pt: 1 }}>
      {/* Coverage indicator — soft-tinted card driven by the same coverage
          summary as the save gate, so it can never disagree. */}
      <Box
        sx={{
          p: 1.25,
          borderRadius: 1.5,
          border: theme => `1px solid ${theme.palette.divider}`,
          backgroundColor: theme =>
            alpha(
              fullyCovered
                ? theme.palette.success.main
                : theme.palette.warning.main,
              0.06
            ),
        }}
      >
        <Stack
          direction="row"
          alignItems="center"
          justifyContent="space-between"
          gap={1.5}
          flexWrap="wrap"
        >
          <Stack direction="row" alignItems="center" gap={0.75} flexWrap="wrap">
            {fullyCovered ? (
              <CheckCircleOutlineIcon
                sx={{ fontSize: 16, color: 'success.main' }}
              />
            ) : (
              <WarningAmberOutlinedIcon
                sx={{ fontSize: 16, color: 'warning.main' }}
              />
            )}
            <Typography sx={{ fontSize: 12.5, fontWeight: 700 }}>
              {cov.total === 0
                ? 'Coverage: add a source to populate columns'
                : `Coverage: ${cov.covered}/${cov.total} source columns mapped${
                    fullyCovered ? ' ✓' : ''
                  }`}
            </Typography>
          </Stack>
          <Button
            variant="outlined"
            size="small"
            startIcon={<RefreshOutlinedIcon sx={{ fontSize: 15 }} />}
            onClick={onResyncSourceColumns}
          >
            Re-sync source columns
          </Button>
        </Stack>

        {cov.missing.length ? (
          <Stack direction="row" gap={0.5} flexWrap="wrap" sx={{ mt: 1 }}>
            <Typography sx={{ fontSize: 11, color: 'text.secondary', mr: 0.5 }}>
              Missing:
            </Typography>
            {cov.missing.map(token => (
              <Chip
                key={token}
                label={token}
                size="small"
                color="warning"
                variant="outlined"
                sx={{ height: 20, fontSize: 10.5, fontFamily: MONO }}
              />
            ))}
          </Stack>
        ) : null}
      </Box>

      <EditableDataGrid
        columns={gridColumns}
        rows={columns}
        getRowId={r => r._rid}
        onRowsChange={onColumnsChange}
        onAddRow={onAddColumn}
        addLabel="Add column"
        activeRowId={activeRid}
        onActiveRowChange={onActiveRidChange}
        height={340}
      />

      <Box
        sx={{
          p: 1.5,
          borderRadius: 1.5,
          border: theme => `1px solid ${theme.palette.divider}`,
        }}
      >
        <Typography
          sx={{
            fontSize: 10,
            fontWeight: 700,
            letterSpacing: '0.04em',
            textTransform: 'uppercase',
            color: 'text.secondary',
            mb: 0.75,
          }}
        >
          SQL expression{active ? ` · ${active.name || '(unnamed column)'}` : ''}
        </Typography>
        {active ? (
          <SqlEditor
            value={active.expr || ''}
            onChange={setActiveExpr}
            schema={editorSchema}
            height={120}
            placeholder="a.npi   ·   coalesce(a.first_name, b.first_name)   ·   sum(a.amount)"
          />
        ) : (
          <Typography sx={{ fontSize: 12.5, color: 'text.secondary' }}>
            Select a column row above to edit its expression.
          </Typography>
        )}
      </Box>

      <Stack direction="row" gap={2} flexWrap="wrap">
        <Box sx={{ flex: 1, minWidth: 240 }}>
          <Autocomplete
            multiple
            options={columnNames}
            value={grain.filter(g => columnNames.includes(g))}
            onChange={(_e, val) => onGrainChange(val)}
            renderTags={(value, getTagProps) =>
              value.map((opt, idx) => (
                <Chip
                  size="small"
                  label={opt}
                  {...getTagProps({ index: idx })}
                  key={opt}
                />
              ))
            }
            renderInput={params => (
              <TextField
                {...params}
                label="Grain (group-by columns)"
                size="small"
                placeholder="empty = row projection"
              />
            )}
          />
        </Box>
        <Box sx={{ flex: 1, minWidth: 240 }}>
          <Autocomplete
            multiple
            options={columnNames}
            value={mergeKeys.filter(k => columnNames.includes(k))}
            onChange={(_e, val) => onMergeKeysChange(val)}
            renderTags={(value, getTagProps) =>
              value.map((opt, idx) => (
                <Chip
                  size="small"
                  label={opt}
                  {...getTagProps({ index: idx })}
                  key={opt}
                />
              ))
            }
            renderInput={params => (
              <TextField
                {...params}
                label="Merge keys"
                size="small"
                placeholder="subset of column names"
              />
            )}
          />
        </Box>
        <Box sx={{ width: 180 }}>
          <Select
            size="small"
            fullWidth
            value={writeMode}
            onChange={e => onWriteModeChange(e.target.value)}
          >
            {WRITE_MODES.map(m => (
              <MenuItem key={m.value} value={m.value}>
                {m.label}
              </MenuItem>
            ))}
          </Select>
          <Typography sx={{ fontSize: 10.5, color: 'text.secondary', mt: 0.5 }}>
            Write mode
          </Typography>
        </Box>
      </Stack>
    </Stack>
  )
}
SchemaMappingTab.propTypes = {
  columns: PropTypes.array.isRequired,
  grain: PropTypes.array.isRequired,
  mergeKeys: PropTypes.array.isRequired,
  writeMode: PropTypes.string.isRequired,
  activeRid: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
  coverage: PropTypes.shape({
    total: PropTypes.number,
    covered: PropTypes.number,
    missing: PropTypes.arrayOf(PropTypes.string),
  }),
  onResyncSourceColumns: PropTypes.func.isRequired,
  onColumnsChange: PropTypes.func.isRequired,
  onGrainChange: PropTypes.func.isRequired,
  onMergeKeysChange: PropTypes.func.isRequired,
  onWriteModeChange: PropTypes.func.isRequired,
  onActiveRidChange: PropTypes.func.isRequired,
  onAddColumn: PropTypes.func.isRequired,
}
