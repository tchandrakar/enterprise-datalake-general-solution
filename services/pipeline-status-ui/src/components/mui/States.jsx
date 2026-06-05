// Shared page components (plain @mui).
//
// Graceful, non-crashing placeholders every page composes so the UI renders
// even when the control-plane API is unreachable:
//   Loading  -> CircularProgress (or `rows` skeleton lines via variant="skeleton")
//   Empty    -> centered "nothing here" message
//   Error    -> centered API-down message (auto-recovers when the API returns)

import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import CircularProgress from '@mui/material/CircularProgress'
import Skeleton from '@mui/material/Skeleton'
import Stack from '@mui/material/Stack'
import Typography from '@mui/material/Typography'
import CloudOffOutlinedIcon from '@mui/icons-material/CloudOffOutlined'
import InboxOutlinedIcon from '@mui/icons-material/InboxOutlined'

/**
 * Loading — a spinner (default) or skeleton rows. Use variant="skeleton" for
 * list/table-shaped loading; default spinner for whole-panel loading.
 */
export function Loading({
  label = '',
  height = 200,
  variant = 'spinner',
  rows = 4,
  rowHeight = 36,
}) {
  if (variant === 'skeleton') {
    return (
      <Stack gap={1} sx={{ p: 1 }}>
        {Array.from({ length: rows }).map((_, i) => (
          // eslint-disable-next-line react/no-array-index-key
          <Skeleton key={i} variant="rounded" height={rowHeight} animation="wave" />
        ))}
      </Stack>
    )
  }
  return (
    <Box
      sx={{
        minHeight: height,
        display: 'flex',
        flexDirection: 'column',
        alignItems: 'center',
        justifyContent: 'center',
        gap: 1.5,
        color: 'text.secondary',
      }}
    >
      <CircularProgress size={28} />
      {label ? <Typography variant="body2">{label}</Typography> : null}
    </Box>
  )
}
Loading.propTypes = {
  label: PropTypes.string,
  height: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  variant: PropTypes.oneOf(['spinner', 'skeleton']),
  rows: PropTypes.number,
  rowHeight: PropTypes.number,
}

function CenteredState({ icon, title, detail, color, action }) {
  return (
    <Box
      sx={{
        py: 6,
        px: 2,
        display: 'flex',
        flexDirection: 'column',
        alignItems: 'center',
        justifyContent: 'center',
        textAlign: 'center',
        color: 'text.secondary',
      }}
    >
      <Box sx={{ color: color || 'text.disabled', fontSize: 40, display: 'flex' }}>
        {icon}
      </Box>
      <Typography
        sx={{ mt: 1.5, fontWeight: 700, fontSize: 14.5, color: 'text.primary' }}
      >
        {title}
      </Typography>
      {detail ? (
        <Typography sx={{ mt: 0.5, fontSize: 12.5, maxWidth: 440 }}>
          {detail}
        </Typography>
      ) : null}
      {action ? <Box sx={{ mt: 2 }}>{action}</Box> : null}
    </Box>
  )
}
CenteredState.propTypes = {
  icon: PropTypes.node.isRequired,
  title: PropTypes.node.isRequired,
  detail: PropTypes.node,
  color: PropTypes.string,
  action: PropTypes.node,
}

export function Empty({
  title = 'Nothing here yet',
  detail = '',
  icon = null,
  action = null,
}) {
  return (
    <CenteredState
      icon={icon || <InboxOutlinedIcon fontSize="inherit" />}
      title={title}
      detail={detail}
      action={action}
    />
  )
}
Empty.propTypes = {
  title: PropTypes.node,
  detail: PropTypes.node,
  icon: PropTypes.node,
  action: PropTypes.node,
}

export function ErrorState({
  title = 'Control-plane API unavailable',
  detail = 'Could not reach the control-plane API. Showing the last data we had, if any. This view recovers automatically when the API is back.',
  action = null,
}) {
  return (
    <CenteredState
      icon={<CloudOffOutlinedIcon fontSize="inherit" />}
      title={title}
      detail={detail}
      color="error.main"
      action={action}
    />
  )
}
ErrorState.propTypes = {
  title: PropTypes.node,
  detail: PropTypes.node,
  action: PropTypes.node,
}
