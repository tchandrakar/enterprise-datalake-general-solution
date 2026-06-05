// Shared page component (plain @mui).
//
// SectionCard — a titled content card (Card + CardHeader + CardContent). The
// header shows `title` (+ optional `subheader` + leading `icon`) on the left and
// an `actions` slot on the right. `noPadding` drops CardContent padding for
// flush content (tables, editors, the DAG canvas). Header chrome is dropped
// entirely when there is neither title nor actions, so it degrades to a plain
// bordered card.

import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import CardHeader from '@mui/material/CardHeader'
import Stack from '@mui/material/Stack'

export default function SectionCard({
  title = null,
  subheader = null,
  icon = null,
  actions = null,
  children = null,
  noPadding = false,
  sx = {},
  contentSx = {},
}) {
  const showHeader = Boolean(title || actions || subheader)
  return (
    <Card sx={{ display: 'flex', flexDirection: 'column', ...sx }}>
      {showHeader ? (
        <CardHeader
          avatar={
            icon ? (
              <Box
                sx={{
                  display: 'flex',
                  alignItems: 'center',
                  color: 'text.secondary',
                  fontSize: 20,
                }}
              >
                {icon}
              </Box>
            ) : undefined
          }
          title={title}
          subheader={subheader}
          action={
            actions ? (
              <Stack direction="row" alignItems="center" gap={1}>
                {actions}
              </Stack>
            ) : undefined
          }
        />
      ) : null}
      <CardContent
        sx={{
          flex: 1,
          minHeight: 0,
          ...(noPadding ? { p: 0, '&:last-child': { p: 0 } } : {}),
          ...contentSx,
        }}
      >
        {children}
      </CardContent>
    </Card>
  )
}

SectionCard.propTypes = {
  title: PropTypes.node,
  subheader: PropTypes.node,
  icon: PropTypes.node,
  actions: PropTypes.node,
  children: PropTypes.node,
  noPadding: PropTypes.bool,
  sx: PropTypes.object,
  contentSx: PropTypes.object,
}
