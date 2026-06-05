// DESIGN LAYER — KPI tile + titled section card. See ./README.md.

import PropTypes from 'prop-types'

import { Box, Card, Stack, Typography } from './primitives'

/** KPI tile: small uppercase label, big value, optional sub + left accent. */
export function StatCard({ label, value, sub = '', accent = '' }) {
  return (
    <Card
      sx={{
        p: 2,
        height: '100%',
        borderLeft: theme =>
          `4px solid ${accent || theme.palette.primary.main}`,
      }}
    >
      <Typography
        sx={{
          fontSize: 11,
          color: 'text.secondary',
          textTransform: 'uppercase',
          letterSpacing: '0.06em',
        }}
      >
        {label}
      </Typography>
      <Typography
        sx={{ fontSize: 26, fontWeight: 700, mt: 0.5, lineHeight: 1.2 }}
      >
        {value}
      </Typography>
      {sub ? (
        <Typography sx={{ fontSize: 11.5, color: 'text.secondary', mt: 0.5 }}>
          {sub}
        </Typography>
      ) : null}
    </Card>
  )
}
StatCard.propTypes = {
  label: PropTypes.string.isRequired,
  value: PropTypes.oneOfType([PropTypes.string, PropTypes.number]).isRequired,
  sub: PropTypes.node,
  accent: PropTypes.string,
}

/** Titled card with an optional actions slot in the header. */
export function SectionCard({
  title = null,
  actions = null,
  children = null,
  sx = {},
  bodySx = {},
}) {
  return (
    <Card sx={{ display: 'flex', flexDirection: 'column', ...sx }}>
      {(title || actions) && (
        <Stack
          direction="row"
          alignItems="center"
          justifyContent="space-between"
          sx={{
            px: 2,
            py: 1.25,
            borderBottom: theme => `1px solid ${theme.palette.divider}`,
          }}
        >
          <Typography sx={{ fontWeight: 700, fontSize: 13 }}>
            {title}
          </Typography>
          {actions ? <Box>{actions}</Box> : null}
        </Stack>
      )}
      <Box sx={{ p: 2, flex: 1, minHeight: 0, ...bodySx }}>{children}</Box>
    </Card>
  )
}
SectionCard.propTypes = {
  title: PropTypes.node,
  actions: PropTypes.node,
  children: PropTypes.node,
  sx: PropTypes.object,
  bodySx: PropTypes.object,
}
