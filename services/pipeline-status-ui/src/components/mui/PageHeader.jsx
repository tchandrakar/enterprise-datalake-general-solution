// Shared page component (plain @mui). Pages import from `src/components/mui`.
//
// PageHeader — the title block at the top of every page: title + optional
// subtitle on the left, an actions slot (buttons, toggles, refresh) on the
// right. Wraps responsively. Set `sticky` to pin it just under the AppBar while
// the page body scrolls.

import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import Stack from '@mui/material/Stack'
import Typography from '@mui/material/Typography'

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
          ? { position: 'sticky', top: 0, zIndex: 3 }
          : {}),
        backgroundColor: 'background.default',
        px: { xs: 2, md: 3 },
        pt: 3,
        pb: 2,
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
          <Typography variant="h5" sx={{ lineHeight: 1.2 }}>
            {title}
          </Typography>
          {subtitle ? (
            <Typography
              variant="body2"
              color="text.secondary"
              sx={{ mt: 0.75 }}
            >
              {subtitle}
            </Typography>
          ) : null}
        </Box>
        {actions ? (
          <Stack
            direction="row"
            gap={1}
            alignItems="center"
            flexShrink={0}
            flexWrap="wrap"
          >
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
