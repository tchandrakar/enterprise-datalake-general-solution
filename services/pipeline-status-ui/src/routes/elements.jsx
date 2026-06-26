import { Suspense, lazy } from 'react'

import { Box, CircularProgress } from '../components/ui'

// Loadable HOC — wraps a lazily-imported page in Suspense with a centered
// spinner fallback. Lazy-loading keeps each route in its own chunk.
const Fallback = () => (
  <Box
    sx={{
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      height: '60vh',
    }}
  >
    <CircularProgress size={32} />
  </Box>
)

const Loadable = Component =>
  function LoadableComponent(props) {
    return (
      <Suspense fallback={<Fallback />}>
        {/* eslint-disable-next-line react/jsx-props-no-spreading */}
        <Component {...props} />
      </Suspense>
    )
  }

export const OverviewPage = Loadable(
  lazy(() => import('../pages/Overview/OverviewPage'))
)
export const PipelinePage = Loadable(
  lazy(() => import('../pages/Pipeline/PipelinePage'))
)
export const TablesPage = Loadable(
  lazy(() => import('../pages/Tables/TablesPage'))
)
export const TableDetailPage = Loadable(
  lazy(() => import('../pages/Tables/TableDetailPage'))
)
export const QueryPage = Loadable(
  lazy(() => import('../pages/Query/QueryPage'))
)
export const TransformsPage = Loadable(
  lazy(() => import('../pages/Transforms/TransformsPage'))
)
export const TransformBuilder = Loadable(
  lazy(() => import('../pages/Transforms/TransformBuilder'))
)
export const OrchestrationsPage = Loadable(
  lazy(() => import('../pages/Orchestrations/OrchestrationsPage'))
)
export const OrchestrationEditor = Loadable(
  lazy(() => import('../pages/Orchestrations/OrchestrationEditor'))
)
export const JobsPage = Loadable(lazy(() => import('../pages/Jobs/JobsPage')))
export const KafkaPage = Loadable(
  lazy(() => import('../pages/Kafka/KafkaPage'))
)
export const SnapshotsPage = Loadable(
  lazy(() => import('../pages/Snapshots/SnapshotsPage'))
)
export const SettingsPage = Loadable(
  lazy(() => import('../pages/Settings/SettingsPage'))
)
export const NotFoundPage = Loadable(
  lazy(() => import('../pages/NotFound/NotFoundPage'))
)
