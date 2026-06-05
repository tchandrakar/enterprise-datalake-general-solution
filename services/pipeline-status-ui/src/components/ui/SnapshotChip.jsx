// DESIGN LAYER — Iceberg snapshot id chip (click to copy). See ./README.md.

import PropTypes from 'prop-types'
import { useState } from 'react'

import { Box, Tooltip, Typography, alpha, useTheme } from './primitives'
import Icon from './Icon'
import { shortenId } from '../../utils/formatters'
import showToast from '../../utils/showToast'

export default function SnapshotChip({
  snapshotId = null,
  label = 'snapshot',
}) {
  const theme = useTheme()
  const [hover, setHover] = useState(false)
  const short = shortenId(snapshotId, 6, 4)
  const primary = theme.palette.primary.main

  const copy = async () => {
    if (snapshotId === null || snapshotId === undefined) return
    try {
      await navigator.clipboard.writeText(String(snapshotId))
      showToast({ type: 'info', message: `Copied ${short}` })
    } catch {
      showToast({ type: 'error', message: 'Clipboard copy failed' })
    }
  }

  const has =
    snapshotId !== null && snapshotId !== undefined && snapshotId !== ''

  return (
    <Tooltip title={has ? `${label}: ${snapshotId}` : 'no snapshot'}>
      <Box
        onClick={copy}
        onMouseEnter={() => setHover(true)}
        onMouseLeave={() => setHover(false)}
        sx={{
          display: 'inline-flex',
          alignItems: 'center',
          gap: 0.5,
          cursor: has ? 'pointer' : 'default',
          backgroundColor: hover ? alpha(primary, 0.12) : alpha(primary, 0.06),
          color: primary,
          borderRadius: 0.75,
          px: 0.75,
          py: 0.25,
          fontSize: 11,
          transition: 'background-color 120ms ease',
        }}
      >
        <Icon name="commit" size={12} color={primary} />
        <Typography
          component="span"
          sx={{
            fontFamily: 'Roboto Mono, monospace',
            fontSize: 11,
            fontWeight: 600,
          }}
        >
          {short}
        </Typography>
      </Box>
    </Tooltip>
  )
}

SnapshotChip.propTypes = {
  snapshotId: PropTypes.oneOfType([PropTypes.string, PropTypes.number]),
  label: PropTypes.string,
}
