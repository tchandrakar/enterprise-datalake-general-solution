// ============================================================================
// Shared MUI page components — the building blocks PAGES compose.
// ============================================================================
//
// Unlike the legacy `src/components/ui/*` design-adapter (still used by the
// React Flow DAG + feature components), these wrap @mui DIRECTLY. Pages may
// import @mui/* freely AND lean on these for the repeated patterns (page header,
// KPI tile, titled card, data grid, status pill, loading/empty/error states) so
// every page looks consistent without re-implementing the chrome.
//
// Usage:  import { PageHeader, StatCard, SectionCard, DataTable, StatusChip,
//                  Loading, Empty, ErrorState } from '@/components/mui'

export { default as PageHeader } from './PageHeader'
export { default as StatCard } from './StatCard'
export { default as SectionCard } from './SectionCard'
export { default as DataTable } from './DataTable'
export { default as StatusChip, normalizeStatus } from './StatusChip'
export { Loading, Empty, ErrorState } from './States'
