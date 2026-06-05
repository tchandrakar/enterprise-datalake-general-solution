// SparkUiTab — prominent "Open Spark UI" link (new tab) for the node's
// sparkUiUrl, plus an optional inline iframe preview. The published port is a
// placeholder in topology.json (the human finalizes it), so we always offer the
// open-in-new-tab affordance and treat the iframe as best-effort.

import PropTypes from 'prop-types'
import { useState } from 'react'

import {
  Box,
  Button,
  EmptyState,
  Icon,
  Stack,
  Typography,
} from '../../../components/ui'
import { configForNode } from '../nodeTypeConfig'

export function SparkUiTab({ node }) {
  const [showFrame, setShowFrame] = useState(false)
  const url = node?.data?.sparkUiUrl || ''
  const config = configForNode(node)
  // The producer (service) reuses this tab but it's really a "Service UI".
  const heading = config.isSpark && !config.isTable ? 'Spark UI' : 'Service UI'

  if (!url) {
    return (
      <EmptyState
        title={`No ${heading} URL`}
        detail="This node does not expose a web UI."
      />
    )
  }

  return (
    <Stack gap={1.5} sx={{ py: 0.5 }}>
      <Stack direction="row" alignItems="center" gap={1} sx={{ flexWrap: 'wrap' }}>
        <Button
          variant="contained"
          startIcon={<Icon name="openInNew" size={16} />}
          component="a"
          href={url}
          target="_blank"
          rel="noopener noreferrer"
        >
          Open {heading}
        </Button>
        <Button variant="outlined" onClick={() => setShowFrame(v => !v)}>
          {showFrame ? 'Hide preview' : 'Preview inline'}
        </Button>
        <Box sx={{ flex: 1 }} />
        <Typography
          sx={{
            fontSize: 11.5,
            color: 'text.secondary',
            fontFamily: 'Roboto Mono, monospace',
          }}
        >
          {url}
        </Typography>
      </Stack>

      <Typography sx={{ fontSize: 11.5, color: 'text.secondary' }}>
        The {heading} port shown here is a placeholder; if the preview is blank,
        open it in a new tab once the published port is finalized.
      </Typography>

      {showFrame ? (
        <Box
          sx={{
            height: 460,
            borderRadius: 1,
            overflow: 'hidden',
            border: t => `1px solid ${t.palette.divider}`,
            backgroundColor: 'background.default',
          }}
        >
          <Box
            component="iframe"
            title={`${heading} — ${node?.id}`}
            src={url}
            sx={{ width: '100%', height: '100%', border: 0 }}
          />
        </Box>
      ) : null}
    </Stack>
  )
}

SparkUiTab.propTypes = { node: PropTypes.object }

export default SparkUiTab
