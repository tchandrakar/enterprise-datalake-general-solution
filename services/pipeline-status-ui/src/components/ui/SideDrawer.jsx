// DESIGN LAYER — right-anchored drawer with a header + close. See ./README.md.

import PropTypes from 'prop-types'

import {
  Box,
  Divider,
  Drawer,
  IconButton,
  Stack,
  Typography,
} from './primitives'
import Icon from './Icon'

export default function SideDrawer({
  open,
  onClose,
  title = null,
  width = 720,
  children = null,
}) {
  return (
    <Drawer
      anchor="right"
      open={open}
      onClose={onClose}
      PaperProps={{ sx: { width: { xs: '100%', sm: width } } }}
    >
      <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%' }}>
        <Stack
          direction="row"
          alignItems="center"
          justifyContent="space-between"
          sx={{ px: 2.5, py: 1.5 }}
        >
          <Box sx={{ minWidth: 0 }}>
            {typeof title === 'string' ? (
              <Typography sx={{ fontWeight: 700, fontSize: 14 }}>
                {title}
              </Typography>
            ) : (
              title
            )}
          </Box>
          <IconButton size="small" onClick={onClose} aria-label="close">
            <Icon name="close" size={18} />
          </IconButton>
        </Stack>
        <Divider />
        <Box sx={{ px: 2.5, py: 1.5, flex: 1, overflowY: 'auto' }}>
          {children}
        </Box>
      </Box>
    </Drawer>
  )
}

SideDrawer.propTypes = {
  open: PropTypes.bool.isRequired,
  onClose: PropTypes.func.isRequired,
  title: PropTypes.node,
  width: PropTypes.oneOfType([PropTypes.number, PropTypes.string]),
  children: PropTypes.node,
}
