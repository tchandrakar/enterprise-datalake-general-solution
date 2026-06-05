// DESIGN LAYER — editable DataGrid wrapper over @mui/x-data-grid (FREE / community).
// See ./README.md. This is the ONLY OTHER module (besides DataGrid.jsx) importing
// @mui/x-data-grid, and it is the single touch point for INLINE-EDITING grids.
//
// Pages pass plain { columns, rows, onRowsChange, getRowId, ... } and get:
//   - inline cell editing committed through processRowUpdate -> onRowsChange
//   - a toolbar "Add" button (label configurable) that appends a blank row
//   - a per-row delete action column
//   - a controlled active-row selection (onActiveRowChange) so a detail editor
//     (e.g. a per-row SqlEditor) can bind to the clicked row
//
// App defaults mirror DataGrid.jsx (compact density, styled header, no row
// selection on click) so editable + read-only grids look identical.

import PropTypes from 'prop-types'

import {
  DataGrid as MuiDataGrid,
  GridActionsCellItem,
  GridToolbarContainer,
} from '@mui/x-data-grid'
import { Box, Button, styled, alpha } from './primitives'
import Icon from './Icon'
import { EmptyState } from './States'

const StyledGrid = styled(MuiDataGrid)(({ theme }) => ({
  border: 'none',
  fontSize: 12.5,
  '& .MuiDataGrid-columnHeaders': {
    backgroundColor: theme.palette.background.default,
  },
  '& .MuiDataGrid-columnHeaderTitle': {
    fontSize: 10.5,
    fontWeight: 700,
    letterSpacing: '0.04em',
    textTransform: 'uppercase',
    color: theme.palette.text.secondary,
  },
  '& .MuiDataGrid-cell': {
    borderColor: theme.palette.divider,
  },
  '& .MuiDataGrid-cell--editing': {
    backgroundColor: alpha(theme.palette.primary.main, 0.06),
  },
  '& .MuiDataGrid-columnSeparator': { display: 'none' },
  '& .MuiDataGrid-row:hover': {
    backgroundColor: alpha(theme.palette.primary.main, 0.04),
  },
  '& .MuiDataGrid-row.clickable': { cursor: 'pointer' },
  '& .MuiDataGrid-row.row-active': {
    backgroundColor: alpha(theme.palette.primary.main, 0.1),
  },
  '& .MuiDataGrid-footerContainer': {
    borderColor: theme.palette.divider,
  },
}))

function GridEmpty() {
  return (
    <Box
      sx={{
        display: 'flex',
        height: '100%',
        alignItems: 'center',
        justifyContent: 'center',
      }}
    >
      <EmptyState title="No columns yet" detail="Add a column to start." icon="inbox" />
    </Box>
  )
}

function makeToolbar(label, onAdd) {
  return function EditableToolbar() {
    return (
      <GridToolbarContainer sx={{ p: 1, borderBottom: t => `1px solid ${t.palette.divider}` }}>
        <Button
          onClick={onAdd}
          size="small"
          variant="outlined"
          startIcon={<Icon name="add" size={16} />}
        >
          {label}
        </Button>
      </GridToolbarContainer>
    )
  }
}

export default function EditableDataGrid({
  columns = [],
  rows = [],
  onRowsChange,
  onAddRow = undefined,
  addLabel = 'Add row',
  getRowId = undefined,
  height = 420,
  density = 'compact',
  activeRowId = undefined,
  onActiveRowChange = undefined,
  showAdd = true,
  showDelete = true,
  ...rest
}) {
  const idOf = getRowId || (r => r.id)

  // Commit an inline edit: replace the row in-place and bubble the new array up.
  const processRowUpdate = newRow => {
    const next = rows.map(r => (idOf(r) === idOf(newRow) ? newRow : r))
    onRowsChange?.(next)
    return newRow
  }

  const handleDelete = id => {
    onRowsChange?.(rows.filter(r => idOf(r) !== id))
  }

  const handleAdd = () => {
    if (onAddRow) onAddRow()
  }

  const gridColumns = showDelete
    ? [
        ...columns,
        {
          field: '__actions',
          type: 'actions',
          headerName: '',
          width: 52,
          getActions: params => [
            <GridActionsCellItem
              key="delete"
              icon={<Icon name="delete" size={18} />}
              label="Delete"
              onClick={() => handleDelete(idOf(params.row))}
            />,
          ],
        },
      ]
    : columns

  return (
    <Box sx={{ height, width: '100%' }}>
      <StyledGrid
        columns={gridColumns}
        rows={rows}
        getRowId={getRowId}
        density={density}
        editMode="cell"
        processRowUpdate={processRowUpdate}
        onProcessRowUpdateError={() => {}}
        onRowClick={params => onActiveRowChange?.(idOf(params.row))}
        getRowClassName={params =>
          [
            onActiveRowChange ? 'clickable' : '',
            activeRowId != null && idOf(params.row) === activeRowId
              ? 'row-active'
              : '',
          ]
            .filter(Boolean)
            .join(' ')
        }
        disableRowSelectionOnClick
        disableColumnMenu
        hideFooter
        slots={{
          noRowsOverlay: GridEmpty,
          ...(showAdd && onAddRow
            ? { toolbar: makeToolbar(addLabel, handleAdd) }
            : {}),
        }}
        {...rest}
      />
    </Box>
  )
}

EditableDataGrid.propTypes = {
  columns: PropTypes.array,
  rows: PropTypes.array,
  onRowsChange: PropTypes.func,
  onAddRow: PropTypes.func,
  addLabel: PropTypes.string,
  getRowId: PropTypes.func,
  height: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  density: PropTypes.oneOf(['compact', 'standard', 'comfortable']),
  activeRowId: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
  onActiveRowChange: PropTypes.func,
  showAdd: PropTypes.bool,
  showDelete: PropTypes.bool,
}
