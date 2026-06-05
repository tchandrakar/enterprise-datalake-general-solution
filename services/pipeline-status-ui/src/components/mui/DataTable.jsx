// Shared page component (plain @mui).
//
// DataTable — a thin, opinionated wrapper over @mui/x-data-grid (FREE /
// community). Pages pass plain { columns, rows, loading, height, getRowId,
// onRowClick }. We supply app defaults (compact density, no row selection,
// styled uppercase header, client-side pagination) plus graceful loading + empty
// overlays so a down API renders an empty grid instead of crashing.

import PropTypes from 'prop-types'

import { DataGrid } from '@mui/x-data-grid'
import Box from '@mui/material/Box'
import { alpha, styled } from '@mui/material/styles'

import { Empty } from './States'

const StyledGrid = styled(DataGrid)(({ theme }) => ({
  border: 'none',
  fontSize: 12.5,
  '--DataGrid-rowBorderColor': theme.palette.divider,
  '& .MuiDataGrid-columnHeaders': {
    backgroundColor: theme.palette.background.default,
  },
  '& .MuiDataGrid-columnHeaderTitle': {
    fontSize: 10.5,
    fontWeight: 700,
    letterSpacing: '0.05em',
    textTransform: 'uppercase',
    color: theme.palette.text.secondary,
  },
  '& .MuiDataGrid-cell': { borderColor: theme.palette.divider },
  '& .MuiDataGrid-columnSeparator': { display: 'none' },
  '& .MuiDataGrid-row:hover': {
    backgroundColor: alpha(theme.palette.primary.main, 0.05),
  },
  '& .MuiDataGrid-row.clickable': { cursor: 'pointer' },
  '& .MuiDataGrid-footerContainer': { borderColor: theme.palette.divider },
  '& .MuiDataGrid-columnHeaders, & .MuiDataGrid-withBorderColor': {
    borderColor: theme.palette.divider,
  },
}))

function GridEmpty({ emptyTitle, emptyDetail }) {
  return (
    <Box
      sx={{
        display: 'flex',
        height: '100%',
        alignItems: 'center',
        justifyContent: 'center',
      }}
    >
      <Empty title={emptyTitle} detail={emptyDetail} />
    </Box>
  )
}
GridEmpty.propTypes = {
  emptyTitle: PropTypes.string,
  emptyDetail: PropTypes.string,
}

export default function DataTable({
  columns = [],
  rows = [],
  loading = false,
  height = 520,
  getRowId = undefined,
  onRowClick = undefined,
  pageSizeOptions = [10, 25, 50, 100],
  initialPageSize = 25,
  density = 'compact',
  emptyTitle = 'No rows',
  emptyDetail = '',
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
          pagination: { paginationModel: { pageSize: initialPageSize, page: 0 } },
        }}
        slots={{
          noRowsOverlay: () => (
            <GridEmpty emptyTitle={emptyTitle} emptyDetail={emptyDetail} />
          ),
        }}
        {...rest}
      />
    </Box>
  )
}

DataTable.propTypes = {
  columns: PropTypes.array,
  rows: PropTypes.array,
  loading: PropTypes.bool,
  height: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  getRowId: PropTypes.func,
  onRowClick: PropTypes.func,
  pageSizeOptions: PropTypes.array,
  initialPageSize: PropTypes.number,
  density: PropTypes.oneOf(['compact', 'standard', 'comfortable']),
  emptyTitle: PropTypes.string,
  emptyDetail: PropTypes.string,
}
