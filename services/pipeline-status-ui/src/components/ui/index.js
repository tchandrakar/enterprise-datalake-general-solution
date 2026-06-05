// ============================================================================
// DESIGN LAYER barrel — the ONLY design-system import surface for pages.
// To reskin (MUI -> HiLabs), reimplement the modules here + swap src/theme.
// See ./README.md for the full contract.
// ============================================================================

// MUI primitives (app-named re-exports)
export * from './primitives'

// Icon adapter
export { default as Icon, Icons } from './Icon'

// Color mode (light/dark) provider + hook — owns the live MUI theme.
export { ColorModeProvider, useColorMode } from './ColorMode'

// App components
export {
  default as StatusPill,
  normalizeStatus,
  getStatusColor,
  getLayerColor,
} from './StatusPill'
export { default as PageHeader } from './PageHeader'
export { default as MetricSparkline } from './MetricSparkline'
export { default as SnapshotChip } from './SnapshotChip'
export { default as DataGrid } from './DataGrid'
export { default as EditableDataGrid } from './EditableDataGrid'
export { default as SqlEditor } from './SqlEditor'
export { default as SideDrawer } from './SideDrawer'
export { default as Tabbed } from './Tabbed'
export { StatCard, SectionCard } from './Cards'
export { LoadingState, EmptyState, ErrorState } from './States'

// App shell pieces
export {
  AppShellRoot,
  AppSidebar,
  AppSidebarItem,
  AppTopBar,
  TopBarIconButton,
  AppBrand,
  SIDEBAR_WIDTH,
  SIDEBAR_WIDTH_COLLAPSED,
  TOPBAR_HEIGHT,
} from './AppShell'
