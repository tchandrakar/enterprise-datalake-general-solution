// Shared page component (plain @mui).
//
// StatCard — a KPI tile: small uppercase label, large value, optional sub line,
// optional leading icon, and an optional trend/delta chip. `color` accepts a
// theme palette key ('primary' | 'success' | 'warning' | 'error' | 'info' |
// 'secondary') or a raw CSS color; it tints the left accent bar + the icon.

import PropTypes from 'prop-types'

import Box from '@mui/material/Box'
import Card from '@mui/material/Card'
import CardContent from '@mui/material/CardContent'
import Stack from '@mui/material/Stack'
import Typography from '@mui/material/Typography'
import { alpha, useTheme } from '@mui/material/styles'

const PALETTE_KEYS = ['primary', 'secondary', 'success', 'warning', 'error', 'info']

function resolveColor(theme, color) {
  if (!color) return theme.palette.primary.main
  if (PALETTE_KEYS.includes(color)) return theme.palette[color].main
  return color
}

export default function StatCard({
  label,
  value,
  sub = '',
  icon = null,
  color = 'primary',
  trend = null,
  onClick = undefined,
}) {
  const theme = useTheme()
  const accent = resolveColor(theme, color)
  const trendColor =
    trend?.direction === 'up'
      ? theme.palette.success.main
      : trend?.direction === 'down'
        ? theme.palette.error.main
        : theme.palette.text.secondary

  return (
    <Card
      onClick={onClick}
      sx={{
        height: '100%',
        position: 'relative',
        overflow: 'hidden',
        transition: 'border-color 120ms ease, box-shadow 120ms ease',
        ...(onClick
          ? {
              cursor: 'pointer',
              '&:hover': {
                borderColor: alpha(accent, 0.5),
                boxShadow: `0 1px 8px ${alpha(accent, 0.16)}`,
              },
            }
          : {}),
        '&::before': {
          content: '""',
          position: 'absolute',
          left: 0,
          top: 0,
          bottom: 0,
          width: 4,
          backgroundColor: accent,
        },
      }}
    >
      <CardContent sx={{ pl: 2.5 }}>
        <Stack direction="row" alignItems="center" justifyContent="space-between" gap={1}>
          <Typography
            variant="overline"
            sx={{ color: 'text.secondary', display: 'block' }}
          >
            {label}
          </Typography>
          {icon ? (
            <Box
              sx={{
                color: accent,
                display: 'flex',
                alignItems: 'center',
                fontSize: 20,
              }}
            >
              {icon}
            </Box>
          ) : null}
        </Stack>

        <Typography
          sx={{ fontSize: 28, fontWeight: 700, mt: 0.5, lineHeight: 1.15 }}
        >
          {value}
        </Typography>

        <Stack direction="row" alignItems="center" gap={1} sx={{ mt: 0.75 }}>
          {trend ? (
            <Typography
              component="span"
              sx={{ fontSize: 12, fontWeight: 700, color: trendColor }}
            >
              {trend.direction === 'up' ? '▲' : trend.direction === 'down' ? '▼' : '–'}{' '}
              {trend.label}
            </Typography>
          ) : null}
          {sub ? (
            <Typography sx={{ fontSize: 12, color: 'text.secondary' }}>
              {sub}
            </Typography>
          ) : null}
        </Stack>
      </CardContent>
    </Card>
  )
}

StatCard.propTypes = {
  label: PropTypes.node.isRequired,
  value: PropTypes.oneOfType([PropTypes.string, PropTypes.number]).isRequired,
  sub: PropTypes.node,
  icon: PropTypes.node,
  color: PropTypes.string,
  trend: PropTypes.shape({
    direction: PropTypes.oneOf(['up', 'down', 'flat']),
    label: PropTypes.node,
  }),
  onClick: PropTypes.func,
}
