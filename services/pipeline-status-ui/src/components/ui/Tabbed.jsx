// DESIGN LAYER — simple controlled tab strip + panel. See ./README.md.
//
// Replaces the old @mui/lab TabContext usage with plain @mui/material Tabs so we
// don't pull @mui/lab. Pages pass `tabs = [{ value, label, render }]`.

import PropTypes from 'prop-types'
import { useState } from 'react'

import { Box, Tab, Tabs } from './primitives'

export default function Tabbed({
  tabs,
  defaultValue = undefined,
  panelSx = {},
}) {
  const first = defaultValue || tabs[0]?.value
  const [value, setValue] = useState(first)
  const active = tabs.find(t => t.value === value) || tabs[0]

  return (
    <Box>
      <Tabs
        value={value}
        onChange={(_e, v) => setValue(v)}
        variant="scrollable"
        scrollButtons="auto"
        sx={{
          minHeight: 38,
          borderBottom: theme => `1px solid ${theme.palette.divider}`,
          '& .MuiTab-root': {
            minHeight: 38,
            textTransform: 'none',
            fontSize: 13,
          },
        }}
      >
        {tabs.map(t => (
          <Tab
            key={t.value}
            value={t.value}
            label={t.label}
            disabled={t.disabled}
          />
        ))}
      </Tabs>
      <Box sx={{ pt: 1.5, ...panelSx }}>
        {active
          ? typeof active.render === 'function'
            ? active.render()
            : active.render
          : null}
      </Box>
    </Box>
  )
}

Tabbed.propTypes = {
  tabs: PropTypes.arrayOf(
    PropTypes.shape({
      value: PropTypes.string.isRequired,
      label: PropTypes.node.isRequired,
      render: PropTypes.oneOfType([PropTypes.func, PropTypes.node]),
      disabled: PropTypes.bool,
    })
  ).isRequired,
  defaultValue: PropTypes.string,
  panelSx: PropTypes.object,
}
