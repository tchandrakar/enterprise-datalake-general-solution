// DESIGN LAYER — application shell pieces. See ./README.md.
//
// AppLayout composes these. They own the chrome (sidebar drawer, top bar) so a
// reskin replaces the chrome here without touching layout logic / routing.

import PropTypes from 'prop-types'

import {
  AppBar,
  Box,
  Drawer,
  IconButton,
  List,
  ListItem,
  ListItemButton,
  ListItemIcon,
  ListItemText,
  Stack,
  Toolbar,
  Tooltip,
  Typography,
  alpha,
  useTheme,
} from './primitives'
import Icon from './Icon'

export const SIDEBAR_WIDTH = 224
export const SIDEBAR_WIDTH_COLLAPSED = 68
export const TOPBAR_HEIGHT = 44

/** Root flex container: fixed sidebar + scrollable content column. */
export function AppShellRoot({ children = null }) {
  return <Box sx={{ display: 'flex', minHeight: '100vh' }}>{children}</Box>
}
AppShellRoot.propTypes = { children: PropTypes.node }

/** Permanent left sidebar with brand + nav slot + optional collapse. */
export function AppSidebar({
  collapsed = false,
  brand = null,
  footer = null,
  children = null,
}) {
  const width = collapsed ? SIDEBAR_WIDTH_COLLAPSED : SIDEBAR_WIDTH
  return (
    <Drawer
      variant="permanent"
      sx={{
        width,
        flexShrink: 0,
        whiteSpace: 'nowrap',
        '& .MuiDrawer-paper': {
          width,
          boxSizing: 'border-box',
          overflowX: 'hidden',
          borderRight: theme => `1px solid ${theme.palette.divider}`,
          backgroundColor: '#0F1B33',
          color: '#E7ECF5',
          transition: 'width 200ms ease',
        },
      }}
    >
      <Box
        sx={{
          height: TOPBAR_HEIGHT,
          display: 'flex',
          alignItems: 'center',
          px: 1.5,
        }}
      >
        {brand}
      </Box>
      <Box sx={{ flex: 1, overflowY: 'auto', overflowX: 'hidden', mt: 1 }}>
        <List dense disablePadding>
          {children}
        </List>
      </Box>
      {footer ? <Box sx={{ p: 1 }}>{footer}</Box> : null}
    </Drawer>
  )
}
AppSidebar.propTypes = {
  collapsed: PropTypes.bool,
  brand: PropTypes.node,
  footer: PropTypes.node,
  children: PropTypes.node,
}

/** One nav row. `active` drives the highlight; `onClick` navigates. */
export function AppSidebarItem({
  icon,
  label,
  active = false,
  collapsed = false,
  onClick = undefined,
}) {
  const theme = useTheme()
  const accent = theme.palette.primary.main
  const item = (
    <ListItem disablePadding sx={{ display: 'block' }}>
      <ListItemButton
        onClick={onClick}
        sx={{
          minHeight: 42,
          px: 2,
          justifyContent: collapsed ? 'center' : 'flex-start',
          color: active ? '#FFFFFF' : '#B7C2D6',
          backgroundColor: active ? alpha(accent, 0.22) : 'transparent',
          borderLeft: active ? `3px solid ${accent}` : '3px solid transparent',
          '&:hover': { backgroundColor: alpha(accent, 0.14), color: '#FFFFFF' },
        }}
      >
        <ListItemIcon
          sx={{
            minWidth: 0,
            mr: collapsed ? 0 : 1.5,
            justifyContent: 'center',
            color: 'inherit',
            fontSize: 20,
          }}
        >
          <Icon name={icon} size={20} color="inherit" />
        </ListItemIcon>
        {!collapsed ? (
          <ListItemText
            primary={label}
            primaryTypographyProps={{
              fontSize: 13,
              fontWeight: active ? 700 : 500,
            }}
          />
        ) : null}
      </ListItemButton>
    </ListItem>
  )
  return collapsed ? (
    <Tooltip title={label} placement="right" arrow>
      {item}
    </Tooltip>
  ) : (
    item
  )
}
AppSidebarItem.propTypes = {
  icon: PropTypes.string.isRequired,
  label: PropTypes.string.isRequired,
  active: PropTypes.bool,
  collapsed: PropTypes.bool,
  onClick: PropTypes.func,
}

/** Sticky top bar with a left slot (collapse + title) and a right actions slot. */
export function AppTopBar({ left = null, right = null }) {
  return (
    <AppBar
      position="sticky"
      elevation={0}
      sx={{
        height: TOPBAR_HEIGHT,
        backgroundColor: 'rgba(249,250,250,0.92)',
        backdropFilter: 'blur(6px)',
        color: 'text.primary',
        borderBottom: theme => `1px solid ${theme.palette.divider}`,
      }}
    >
      <Toolbar
        variant="dense"
        sx={{ minHeight: TOPBAR_HEIGHT, height: TOPBAR_HEIGHT, px: 2 }}
      >
        <Stack
          direction="row"
          alignItems="center"
          gap={1}
          sx={{ flex: 1, minWidth: 0 }}
        >
          {left}
        </Stack>
        <Stack direction="row" alignItems="center" gap={0.5}>
          {right}
        </Stack>
      </Toolbar>
    </AppBar>
  )
}
AppTopBar.propTypes = { left: PropTypes.node, right: PropTypes.node }

/** Small icon button used in the top bar (collapse, refresh). */
export function TopBarIconButton({
  icon,
  label,
  onClick = undefined,
  color = 'text.secondary',
}) {
  return (
    <Tooltip title={label}>
      <IconButton
        size="small"
        onClick={onClick}
        aria-label={label}
        sx={{ color }}
      >
        <Icon name={icon} size={20} color="inherit" />
      </IconButton>
    </Tooltip>
  )
}
TopBarIconButton.propTypes = {
  icon: PropTypes.string.isRequired,
  label: PropTypes.string.isRequired,
  onClick: PropTypes.func,
  color: PropTypes.string,
}

/** Brand block (logo dot + title), collapses to just the dot. */
export function AppBrand({
  title = 'Datalake POC',
  collapsed = false,
  onClick = undefined,
}) {
  return (
    <Stack
      direction="row"
      alignItems="center"
      gap={1}
      onClick={onClick}
      sx={{ cursor: onClick ? 'pointer' : 'default', minWidth: 0 }}
    >
      <Box
        sx={{
          width: 26,
          height: 26,
          borderRadius: 1,
          flexShrink: 0,
          background: 'linear-gradient(135deg,#2A6AF1,#5A6ACF)',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          color: '#fff',
          fontWeight: 800,
          fontSize: 13,
        }}
      >
        H
      </Box>
      {!collapsed ? (
        <Typography
          sx={{
            color: '#fff',
            fontWeight: 700,
            fontSize: 13.5,
            whiteSpace: 'nowrap',
          }}
        >
          {title}
        </Typography>
      ) : null}
    </Stack>
  )
}
AppBrand.propTypes = {
  title: PropTypes.string,
  collapsed: PropTypes.bool,
  onClick: PropTypes.func,
}
