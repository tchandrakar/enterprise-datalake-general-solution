// DESIGN LAYER — graceful non-crash placeholders. See ./README.md.
//
// Every page composes these so the app renders even when the control-plane API
// is unreachable: LoadingState (skeletons) -> then ErrorState (API down) or
// EmptyState (no data). Pages never throw on missing/empty data.

import PropTypes from 'prop-types'

import { Box, Stack, Typography, Skeleton } from './primitives'
import Icon from './Icon'

export function LoadingState({ rows = 4, height = 36 }) {
  return (
    <Stack gap={1} sx={{ p: 1 }}>
      {Array.from({ length: rows }).map((_, i) => (
        // eslint-disable-next-line react/no-array-index-key
        <Skeleton key={i} variant="rounded" height={height} animation="wave" />
      ))}
    </Stack>
  )
}
LoadingState.propTypes = { rows: PropTypes.number, height: PropTypes.number }

function CenteredState({ icon, title, detail = '', color = '' }) {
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
      <Icon name={icon} size={36} color={color || 'inherit'} />
      <Typography
        sx={{ mt: 1, fontWeight: 600, fontSize: 14, color: 'text.primary' }}
      >
        {title}
      </Typography>
      {detail ? (
        <Typography sx={{ mt: 0.5, fontSize: 12.5, maxWidth: 420 }}>
          {detail}
        </Typography>
      ) : null}
    </Box>
  )
}
CenteredState.propTypes = {
  icon: PropTypes.string.isRequired,
  title: PropTypes.string.isRequired,
  detail: PropTypes.string,
  color: PropTypes.string,
}

export function EmptyState({
  title = 'Nothing here yet',
  detail = '',
  icon = 'inbox',
}) {
  return <CenteredState icon={icon} title={title} detail={detail} />
}
EmptyState.propTypes = {
  title: PropTypes.string,
  detail: PropTypes.string,
  icon: PropTypes.string,
}

export function ErrorState({
  title = 'Control-plane API unavailable',
  detail = 'Could not reach the control-plane API. Showing the last data we had, if any. This view will recover automatically when the API is back.',
}) {
  return (
    <CenteredState
      icon="cloudOff"
      title={title}
      detail={detail}
      color="#BE244F"
    />
  )
}
ErrorState.propTypes = { title: PropTypes.string, detail: PropTypes.string }
