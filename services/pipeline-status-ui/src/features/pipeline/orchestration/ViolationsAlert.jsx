// ViolationsAlert — inline R1–R15 violations panel, modeled on the
// TransformBuilder's validation Alert (docs/04 §7.5). BLOCK violations render as
// a single error Alert and gate Save; WARN violations render as a warning Alert
// and are allowed. Each line shows the rule id + the offending node/port so the
// operator knows exactly what to fix.
//
// Design from components/ui only.

import PropTypes from 'prop-types'

import { Alert, AlertTitle, Box, Stack, Typography } from '../../../components/ui'
import { LEVEL } from './validateGraph'

function ViolationLine({ violation }) {
  return (
    <Typography sx={{ fontSize: 12.5 }}>
      <Box
        component="span"
        sx={{ fontWeight: 800, fontFamily: 'monospace', mr: 0.75 }}
      >
        {violation.rule}
      </Box>
      {violation.message}
      {violation.nodeId ? (
        <Box component="span" sx={{ color: 'text.secondary' }}>
          {' '}
          · {violation.nodeId}
          {violation.port ? `/${violation.port}` : ''}
        </Box>
      ) : null}
    </Typography>
  )
}
ViolationLine.propTypes = { violation: PropTypes.object.isRequired }

export default function ViolationsAlert({ violations = [], sx = {} }) {
  const blocking = violations.filter(v => v.level === LEVEL.BLOCK)
  const warnings = violations.filter(v => v.level === LEVEL.WARN)

  if (!blocking.length && !warnings.length) return null

  return (
    <Stack gap={1.5} sx={sx}>
      {blocking.length ? (
        <Alert severity="error">
          <AlertTitle sx={{ fontSize: 13, fontWeight: 700 }}>
            {blocking.length} blocking violation{blocking.length > 1 ? 's' : ''} —
            fix before saving
          </AlertTitle>
          <Stack gap={0.25}>
            {blocking.map((v, i) => (
              // eslint-disable-next-line react/no-array-index-key
              <ViolationLine key={`b${i}`} violation={v} />
            ))}
          </Stack>
        </Alert>
      ) : null}
      {warnings.length ? (
        <Alert severity="warning">
          <AlertTitle sx={{ fontSize: 13, fontWeight: 700 }}>
            {warnings.length} warning{warnings.length > 1 ? 's' : ''} — allowed,
            but review
          </AlertTitle>
          <Stack gap={0.25}>
            {warnings.map((v, i) => (
              // eslint-disable-next-line react/no-array-index-key
              <ViolationLine key={`w${i}`} violation={v} />
            ))}
          </Stack>
        </Alert>
      ) : null}
    </Stack>
  )
}

ViolationsAlert.propTypes = {
  violations: PropTypes.array,
  sx: PropTypes.object,
}
