import { useState } from 'react'
import PropTypes from 'prop-types'
import { Outlet, useLocation, useNavigate } from 'react-router-dom'

import AppBar from '@mui/material/AppBar'
import Box from '@mui/material/Box'
import Chip from '@mui/material/Chip'
import Divider from '@mui/material/Divider'
import Drawer from '@mui/material/Drawer'
import IconButton from '@mui/material/IconButton'
import List from '@mui/material/List'
import ListItem from '@mui/material/ListItem'
import ListItemButton from '@mui/material/ListItemButton'
import ListItemIcon from '@mui/material/ListItemIcon'
import ListItemText from '@mui/material/ListItemText'
import Stack from '@mui/material/Stack'
import Toolbar from '@mui/material/Toolbar'
import Tooltip from '@mui/material/Tooltip'
import Typography from '@mui/material/Typography'
import useMediaQuery from '@mui/material/useMediaQuery'
import { alpha, useTheme } from '@mui/material/styles'

import DashboardOutlinedIcon from '@mui/icons-material/DashboardOutlined'
import AccountTreeOutlinedIcon from '@mui/icons-material/AccountTreeOutlined'
import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'
import TransformOutlinedIcon from '@mui/icons-material/TransformOutlined'
import SchemaOutlinedIcon from '@mui/icons-material/SchemaOutlined'
import SearchOutlinedIcon from '@mui/icons-material/SearchOutlined'
import MemoryOutlinedIcon from '@mui/icons-material/MemoryOutlined'
import HubOutlinedIcon from '@mui/icons-material/HubOutlined'
import HistoryOutlinedIcon from '@mui/icons-material/HistoryOutlined'
import SettingsOutlinedIcon from '@mui/icons-material/SettingsOutlined'
import MenuIcon from '@mui/icons-material/Menu'
import MenuOpenIcon from '@mui/icons-material/MenuOpen'
import RefreshIcon from '@mui/icons-material/Refresh'
import LightModeOutlinedIcon from '@mui/icons-material/LightModeOutlined'
import DarkModeOutlinedIcon from '@mui/icons-material/DarkModeOutlined'

import { ROUTES } from '../routes'
import { useColorMode } from '../components/ui'
import NotificationBell from '../features/notifications/NotificationBell'
import NotificationsListener from '../lib/notifications/NotificationsListener'
import { useDispatch } from '../redux/store'
import { pipelineApi } from '../redux/services/pipelineApi'

/**
 * AppLayout — modern MUI dashboard shell (built on @mui DIRECTLY).
 *
 *   <AppBar>  fixed top bar: menu toggle, page title, env chip, theme toggle,
 *             refresh, notification bell.
 *   <Drawer>  left nav: brand + MUI List over ROUTES with active highlight.
 *             Permanent + collapsible on desktop (full ↔ icon-rail); temporary
 *             overlay on mobile (xs/sm).
 *   <Outlet/> the routed page, in a scrollable content column.
 *
 * The color mode is owned by ColorModeProvider (components/ui/ColorMode) — the
 * top-bar toggle flips it via useColorMode(). NotificationsListener (headless
 * /events poller) and NotificationBell keep working unchanged. The React Flow
 * DAG and the rest of components/ui are untouched.
 */
const SIDEBAR_WIDTH = 236
const SIDEBAR_WIDTH_COLLAPSED = 72
const TOPBAR_HEIGHT = 56

const ENV_LABEL = import.meta.env.MODE === 'production' ? 'prod' : 'dev'

// ROUTES[].icon key -> MUI icon component (the shell owns its own icon vocab now).
const NAV_ICONS = {
  overview: DashboardOutlinedIcon,
  pipeline: AccountTreeOutlinedIcon,
  tables: TableChartOutlinedIcon,
  transforms: TransformOutlinedIcon,
  orchestrations: SchemaOutlinedIcon,
  query: SearchOutlinedIcon,
  jobs: MemoryOutlinedIcon,
  kafka: HubOutlinedIcon,
  snapshots: HistoryOutlinedIcon,
  settings: SettingsOutlinedIcon,
}

function isActive(pathname, route) {
  if (route.path === '/') return pathname === '/'
  return pathname === route.path || pathname.startsWith(`${route.path}/`)
}

function Brand({ collapsed, onClick }) {
  return (
    <Stack
      direction="row"
      alignItems="center"
      gap={1.25}
      onClick={onClick}
      sx={{ cursor: onClick ? 'pointer' : 'default', minWidth: 0, px: 0.5 }}
    >
      <Box
        sx={{
          width: 30,
          height: 30,
          borderRadius: 1.5,
          flexShrink: 0,
          background: 'linear-gradient(135deg,#2A6AF1,#5A6ACF)',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          color: '#fff',
          fontWeight: 800,
          fontSize: 15,
          boxShadow: '0 2px 8px rgba(42,106,241,0.35)',
        }}
      >
        H
      </Box>
      {!collapsed ? (
        <Box sx={{ minWidth: 0 }}>
          <Typography
            sx={{ fontWeight: 800, fontSize: 14, lineHeight: 1.1, whiteSpace: 'nowrap' }}
          >
            Datalake POC
          </Typography>
          <Typography
            sx={{ fontSize: 10.5, color: 'text.secondary', whiteSpace: 'nowrap' }}
          >
            Control Plane
          </Typography>
        </Box>
      ) : null}
    </Stack>
  )
}
Brand.propTypes = {
  collapsed: PropTypes.bool,
  onClick: PropTypes.func,
}

function NavList({ collapsed, pathname, onNavigate }) {
  const theme = useTheme()
  const accent = theme.palette.primary.main
  return (
    <List sx={{ px: 1, py: 1 }}>
      {ROUTES.map(r => {
        const active = isActive(pathname, r)
        const IconCmp = NAV_ICONS[r.icon] || DashboardOutlinedIcon
        const button = (
          <ListItem key={r.path} disablePadding sx={{ display: 'block', mb: 0.25 }}>
            <ListItemButton
              onClick={() => onNavigate(r.path)}
              sx={{
                minHeight: 42,
                px: collapsed ? 0 : 1.5,
                justifyContent: collapsed ? 'center' : 'flex-start',
                color: active ? accent : 'text.secondary',
                backgroundColor: active ? alpha(accent, 0.12) : 'transparent',
                '&:hover': {
                  backgroundColor: active
                    ? alpha(accent, 0.18)
                    : 'action.hover',
                  color: active ? accent : 'text.primary',
                },
              }}
            >
              <ListItemIcon
                sx={{
                  minWidth: 0,
                  mr: collapsed ? 0 : 1.5,
                  justifyContent: 'center',
                  color: 'inherit',
                }}
              >
                <IconCmp sx={{ fontSize: 21 }} />
              </ListItemIcon>
              {!collapsed ? (
                <ListItemText
                  primary={r.label}
                  primaryTypographyProps={{
                    fontSize: 13.5,
                    fontWeight: active ? 700 : 500,
                  }}
                />
              ) : null}
            </ListItemButton>
          </ListItem>
        )
        return collapsed ? (
          <Tooltip key={r.path} title={r.label} placement="right" arrow>
            {button}
          </Tooltip>
        ) : (
          button
        )
      })}
    </List>
  )
}
NavList.propTypes = {
  collapsed: PropTypes.bool,
  pathname: PropTypes.string.isRequired,
  onNavigate: PropTypes.func.isRequired,
}

export default function AppLayout() {
  const navigate = useNavigate()
  const dispatch = useDispatch()
  const theme = useTheme()
  const { pathname } = useLocation()
  const { mode, toggle: toggleColorMode } = useColorMode()

  const isMobile = useMediaQuery(theme.breakpoints.down('md'))
  const [collapsed, setCollapsed] = useState(false) // desktop icon-rail
  const [mobileOpen, setMobileOpen] = useState(false) // mobile overlay

  const current = ROUTES.find(r => isActive(pathname, r))
  const pageTitle = current?.label || 'Control Plane'
  const drawerWidth =
    !isMobile && collapsed ? SIDEBAR_WIDTH_COLLAPSED : SIDEBAR_WIDTH

  // Manual refresh — invalidate the hot RTK Query tags so every mounted query
  // refetches now (polling already keeps things fresh; this is the explicit pull).
  const refreshAll = () => {
    dispatch(
      pipelineApi.util.invalidateTags([
        'Topology',
        'Status',
        'Tables',
        'Jobs',
        'Kafka',
        'Snapshots',
        'Events',
      ])
    )
  }

  const onNavigate = path => {
    navigate(path)
    if (isMobile) setMobileOpen(false)
  }

  const drawerContent = (
    <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%' }}>
      <Toolbar
        variant="dense"
        sx={{
          minHeight: TOPBAR_HEIGHT,
          height: TOPBAR_HEIGHT,
          px: 1.5,
          display: 'flex',
          alignItems: 'center',
        }}
      >
        <Brand
          collapsed={!isMobile && collapsed}
          onClick={() => onNavigate('/')}
        />
      </Toolbar>
      <Divider />
      <Box sx={{ flex: 1, overflowY: 'auto', overflowX: 'hidden' }}>
        <NavList
          collapsed={!isMobile && collapsed}
          pathname={pathname}
          onNavigate={onNavigate}
        />
      </Box>
    </Box>
  )

  return (
    <Box sx={{ display: 'flex', minHeight: '100vh' }}>
      {/* Headless poller: drives /events at 2s, feeds the notification middleware. */}
      <NotificationsListener />

      {/* Top bar */}
      <AppBar
        position="fixed"
        elevation={0}
        sx={{
          zIndex: theme.zIndex.drawer + 1,
          backgroundColor: alpha(theme.palette.background.paper, 0.85),
          backdropFilter: 'blur(8px)',
          color: 'text.primary',
          borderBottom: `1px solid ${theme.palette.divider}`,
        }}
      >
        <Toolbar variant="dense" sx={{ minHeight: TOPBAR_HEIGHT, height: TOPBAR_HEIGHT, px: { xs: 1.5, md: 2 } }}>
          <IconButton
            size="small"
            edge="start"
            aria-label="toggle navigation"
            onClick={() =>
              isMobile ? setMobileOpen(o => !o) : setCollapsed(c => !c)
            }
            sx={{ mr: 1, color: 'text.secondary' }}
          >
            {(!isMobile && collapsed) || (isMobile && !mobileOpen) ? (
              <MenuIcon />
            ) : (
              <MenuOpenIcon />
            )}
          </IconButton>

          <Typography sx={{ fontWeight: 700, fontSize: 15 }}>
            {pageTitle}
          </Typography>

          <Box sx={{ flex: 1 }} />

          <Stack direction="row" alignItems="center" gap={0.5}>
            <Chip
              label={ENV_LABEL}
              size="small"
              color={ENV_LABEL === 'prod' ? 'primary' : 'default'}
              variant="outlined"
              sx={{
                height: 22,
                fontSize: 10.5,
                textTransform: 'uppercase',
                fontWeight: 700,
                letterSpacing: '0.04em',
              }}
            />
            <Tooltip
              title={mode === 'dark' ? 'Switch to light theme' : 'Switch to dark theme'}
            >
              <IconButton
                size="small"
                onClick={toggleColorMode}
                aria-label="toggle color mode"
                sx={{ color: 'text.secondary' }}
              >
                {mode === 'dark' ? (
                  <LightModeOutlinedIcon fontSize="small" />
                ) : (
                  <DarkModeOutlinedIcon fontSize="small" />
                )}
              </IconButton>
            </Tooltip>
            <Tooltip title="Refresh data">
              <IconButton
                size="small"
                onClick={refreshAll}
                aria-label="refresh data"
                sx={{ color: 'text.secondary' }}
              >
                <RefreshIcon fontSize="small" />
              </IconButton>
            </Tooltip>
            <NotificationBell />
          </Stack>
        </Toolbar>
      </AppBar>

      {/* Left navigation drawer — temporary overlay on mobile, permanent on desktop */}
      {isMobile ? (
        <Drawer
          variant="temporary"
          open={mobileOpen}
          onClose={() => setMobileOpen(false)}
          ModalProps={{ keepMounted: true }}
          sx={{
            '& .MuiDrawer-paper': {
              width: SIDEBAR_WIDTH,
              boxSizing: 'border-box',
              borderRight: `1px solid ${theme.palette.divider}`,
              backgroundColor: 'background.paper',
              backgroundImage: 'none',
            },
          }}
        >
          {drawerContent}
        </Drawer>
      ) : (
        <Drawer
          variant="permanent"
          sx={{
            width: drawerWidth,
            flexShrink: 0,
            whiteSpace: 'nowrap',
            '& .MuiDrawer-paper': {
              width: drawerWidth,
              boxSizing: 'border-box',
              overflowX: 'hidden',
              borderRight: `1px solid ${theme.palette.divider}`,
              backgroundColor: 'background.paper',
              backgroundImage: 'none',
              transition: theme.transitions.create('width', {
                easing: theme.transitions.easing.sharp,
                duration: theme.transitions.duration.shorter,
              }),
            },
          }}
        >
          {drawerContent}
        </Drawer>
      )}

      {/* Content column */}
      <Box
        component="main"
        sx={{
          flexGrow: 1,
          minWidth: 0,
          display: 'flex',
          flexDirection: 'column',
          backgroundColor: 'background.default',
        }}
      >
        <Toolbar variant="dense" sx={{ minHeight: TOPBAR_HEIGHT, height: TOPBAR_HEIGHT }} />
        <Box sx={{ flex: 1, minHeight: `calc(100vh - ${TOPBAR_HEIGHT}px)` }}>
          <Outlet />
        </Box>
      </Box>
    </Box>
  )
}
