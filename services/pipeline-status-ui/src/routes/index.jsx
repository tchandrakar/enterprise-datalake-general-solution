import { createBrowserRouter } from 'react-router-dom'

import AppLayout from '../layouts/AppLayout'
import {
  OverviewPage,
  PipelinePage,
  TablesPage,
  TableDetailPage,
  QueryPage,
  TransformsPage,
  TransformBuilder,
  OrchestrationsPage,
  OrchestrationEditor,
  JobsPage,
  KafkaPage,
  SnapshotsPage,
  SettingsPage,
  NotFoundPage,
} from './elements'

/**
 * URL-based router (createBrowserRouter — history API, NOT hash). Every page
 * owns a real path, so a browser refresh on any URL re-renders that same page
 * (deep-linking). Detail pages read params via useParams. The nginx/Vite SPA
 * fallback rewrites unknown paths to index.html so refresh works in production.
 *
 * Route table:
 *   /                          Overview
 *   /pipeline                  Pipeline (DAG)
 *   /tables                    Tables list
 *   /tables/:namespace/:table  Table detail
 *   /transforms                Transform builder list
 *   /transforms/:id            Transform builder editor (":id" may be "new")
 *   /query                     Query console
 *   /jobs                      Jobs
 *   /kafka                     Kafka
 *   /snapshots                 Snapshots
 *   /settings                  Settings
 *   *                          NotFound
 */
export const ROUTES = [
  { path: '/', label: 'Overview', icon: 'overview', index: true },
  { path: '/pipeline', label: 'Pipeline', icon: 'pipeline' },
  { path: '/tables', label: 'Tables', icon: 'tables' },
  { path: '/transforms', label: 'Transforms', icon: 'transforms' },
  { path: '/orchestrations', label: 'Orchestrations', icon: 'orchestrations' },
  { path: '/query', label: 'Query', icon: 'query' },
  { path: '/jobs', label: 'Jobs', icon: 'jobs' },
  { path: '/kafka', label: 'Kafka', icon: 'kafka' },
  { path: '/snapshots', label: 'Snapshots', icon: 'snapshots' },
  { path: '/settings', label: 'Settings', icon: 'settings' },
]

export const router = createBrowserRouter([
  {
    path: '/',
    element: <AppLayout />,
    children: [
      { index: true, element: <OverviewPage /> },
      { path: 'pipeline', element: <PipelinePage /> },
      { path: 'tables', element: <TablesPage /> },
      { path: 'tables/:namespace/:table', element: <TableDetailPage /> },
      { path: 'transforms', element: <TransformsPage /> },
      { path: 'transforms/:id', element: <TransformBuilder /> },
      { path: 'orchestrations', element: <OrchestrationsPage /> },
      { path: 'orchestrations/:id', element: <OrchestrationEditor /> },
      { path: 'query', element: <QueryPage /> },
      { path: 'jobs', element: <JobsPage /> },
      { path: 'kafka', element: <KafkaPage /> },
      { path: 'snapshots', element: <SnapshotsPage /> },
      { path: 'settings', element: <SettingsPage /> },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
])

export default router
