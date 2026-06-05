// DESIGN LAYER — DataGrid wrapper over @mui/x-data-grid (FREE / community).
// See ./README.md. This is the ONLY module importing @mui/x-data-grid.
//
// Pages pass plain { columns, rows, loading, height, getRowId, onRowClick }.
// We supply app defaults (compact density, no row-selection, styled header,
// client-side pagination) and a graceful empty overlay so a down API renders an
// empty grid rather than crashing.

import PropTypes from 'prop-types'

import { DataGrid as MuiDataGrid } from '@mui/x-data-grid'
import { Box, styled, alpha } from './primitives'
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
  '& .MuiDataGrid-columnSeparator': { display: 'none' },
  '& .MuiDataGrid-row:hover': {
    backgroundColor: alpha(theme.palette.primary.main, 0.04),
  },
  '& .MuiDataGrid-row.clickable': { cursor: 'pointer' },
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
      <EmptyState title="No rows" detail="" icon="inbox" />
    </Box>
  )
}

export default function DataGrid({
  columns = [],
  rows = [],
  loading = false,
  height = 520,
  getRowId = undefined,
  onRowClick = undefined,
  pageSizeOptions = [10, 25, 50, 100],
  initialPageSize = 25,
  density = 'compact',
  ...rest
}) {
  return (
    <Box sx={{ height, width: '100%' }}>
      <StyledGrid
        columns={columns}
        rows={rows}
        loading={loading}
        getRowId={getRowId}
        onRowClick={onRowClick}
        getRowClassName={() => (onRowClick ? 'clickable' : '')}
        density={density}
        disableRowSelectionOnClick
        disableColumnMenu
        pageSizeOptions={pageSizeOptions}
        initialState={{
          pagination: {
            paginationModel: { pageSize: initialPageSize, page: 0 },
          },
        }}
        slots={{ noRowsOverlay: GridEmpty }}
        {...rest}
      />
    </Box>
  )
}

DataGrid.propTypes = {
  columns: PropTypes.array,
  rows: PropTypes.array,
  loading: PropTypes.bool,
  height: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  getRowId: PropTypes.func,
  onRowClick: PropTypes.func,
  pageSizeOptions: PropTypes.array,
  initialPageSize: PropTypes.number,
  density: PropTypes.oneOf(['compact', 'standard', 'comfortable']),
}
