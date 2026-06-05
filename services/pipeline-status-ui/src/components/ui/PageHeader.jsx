// DESIGN LAYER — sticky page header. See ./README.md.

import PropTypes from 'prop-types'

import { Box, Stack, Typography } from './primitives'

export default function PageHeader({
  title,
  subtitle = null,
  actions = null,
  sticky = false,
}) {
  return (
    <Box
      sx={{
        ...(sticky
          ? {
              position: 'sticky',
              top: 44, // sits just under the AppTopBar
              zIndex: 2,
            }
          : {}),
        backgroundColor: 'background.default',
        px: 3,
        pt: 3,
        pb: 1.5,
      }}
    >
      <Stack
        direction="row"
        justifyContent="space-between"
        alignItems="flex-start"
        gap={2}
        flexWrap="wrap"
      >
        <Box sx={{ minWidth: 0 }}>
          <Typography variant="h6">{title}</Typography>
          {subtitle ? (
            <Typography variant="body2" color="text.secondary" sx={{ mt: 0.5 }}>
              {subtitle}
            </Typography>
          ) : null}
        </Box>
        {actions ? (
          <Stack direction="row" gap={1} alignItems="center" flexShrink={0}>
            {actions}
          </Stack>
        ) : null}
      </Stack>
    </Box>
  )
}

PageHeader.propTypes = {
  title: PropTypes.node.isRequired,
  subtitle: PropTypes.node,
  actions: PropTypes.node,
  sticky: PropTypes.bool,
}
