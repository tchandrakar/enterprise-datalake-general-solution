# Datalake POC Pipeline-Status UI — Architectural Proposal

## A. Inherited stack

**Keep verbatim from `mcheck-provider-web-ui-v2/package.json`:**

| Package | Version | Why |
|---|---|---|
| `react` | `18.2.0` | Pinned — peer of every Hilabs/MUI package below |
| `react-dom` | `18.2.0` | Same |
| `react-router-dom` | `^6.x` | `createBrowserRouter` + `Loadable` HOC pattern |
| `vite` | `^5.x` | Build tool; matches existing `index.html` + `src/index.jsx` bootstrap |
| `@hilabs-react-ui-components/theme` | match lockfile | The only theme provider actually mounted in prod (`App.jsx`) |
| `@hilabs-react-ui-components/core` | match lockfile | `HilabsBox`, `HilabsStack`, `HilabsTypography`, `HilabsChip`, `HilabsTabs`, `HilabsTooltip`, `HilabsDrawer`, `HilabsButton`, `HilabsTable*` |
| `@hilabs-react-ui-components/icons` | match lockfile | `HilabsIconify` wrapper around Iconify packs (`mdi:`, `material-symbols:`, `solar:`, `carbon:`) |
| `@hilabs-react-ui-components/layout` | match lockfile | Layout helpers used by `BaseLayout` |
| `@hilabs-react-ui-components/utils` | match lockfile | `HilabsStyled`, `HilabsAlpha` |
| `@mui/material` | `^5.16.13` | MUI v5 — every Hilabs wrapper is built on top of this exact major |
| `@mui/lab` | `^5.0.0-alpha.164` | TabContext + LoadingButton (used in `TabSection`, every page header) |
| `@mui/icons-material` | `^6.1.1` | Used by `StatusMenu` and friends |
| `@mui/x-data-grid` | `^7.23.5` | Base DataGrid for batch history |
| `@mui/x-data-grid-pro` | match lockfile | `MuiDataGridPro.jsx` wrapper depends on this; license key already in `App.jsx` |
| `@mui/styled-engine-sc` | match lockfile | `styled-components` engine for MUI (critical — keeps `HilabsStyled` working) |
| `@mui/x-date-pickers` | `^6.20.2` | `DateRangePicker` (batch history time-window) |
| `@emotion/react` | `^11.14.0` | Required by MUI v5 |
| `@emotion/styled` | `^11.14.0` | Same |
| `styled-components` | `^6.1.13` | Peer of `@mui/styled-engine-sc` |
| `@reduxjs/toolkit` | match lockfile | RTK Query (new pattern used in `NetworkCompetitiveness`, `CustomizeReport`) |
| `react-redux` | match lockfile | Store binding |
| `notistack` | match lockfile | Snackbar provider (`showToast.js`) |
| `react-helmet-async` | match lockfile | `<HTMLHead title="..." />` |
| `prop-types` | match lockfile | Every component in `src/components/` uses PropTypes — keep the convention |
| `framer-motion` | `10.15.0` | Already in `package.json`, barely used — finally put to work on edge packet animations |
| `highcharts` | `11.2.0` | For throughput/lag time-series in the drilldown drawer |
| `highcharts-react-official` | `3.2.1` | Same |
| `react-hook-form` | match lockfile | `hook-form/` wrappers (only if we add a Settings page) |
| `axios` | match lockfile | The legacy `doRequest` wrapper from `src/lib/api/api.js` — RTK Query baseQuery wraps it |

**New dependencies (DAG canvas only):**

| Package | Version | Why (one line) |
|---|---|---|
| `@xyflow/react` | `^12.4.0` | DAG canvas; React-18 first-class, MIT, ~45 KB gz, custom React nodes — no precedent for `cytoscape`/`d3-force` in the repo |
| `dagre` | `^0.8.5` | One-shot left-to-right layout for arbitrary DAGs; ~12 KB gz |

That is the entire delta. No WebSocket library, no SSE polyfill, no charting library beyond Highcharts (already present), no `mermaid`, no `react-flow` (use the rebranded `@xyflow/react` for new installs).

---

## B. Theme adoption

**Depend on the legacy theme package — `HilabsThemeProvider` from `@hilabs-react-ui-components/theme`.** The newer `@hilabs/styles` system in `src/newUI/NewThemeProvider.jsx` is staged but not mounted anywhere in `App.jsx`/routes — do not pre-migrate.

**Mirror these files verbatim** from `mcheck-provider-web-ui-v2`:

1. `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/index.css` (the `* { font-family: 'Satoshi' !important }` override is load-bearing — without it MUI's `Public Sans` shows through)
2. `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/assets/fonts/Satoshi-Medium.woff2`
3. `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/index.jsx` bootstrap (createRoot + `import './index.css'`)

**Wrap the app** (mirror of `mcheck-provider-web-ui-v2/src/App.jsx` lines around the provider tree):

```jsx
import { HilabsThemeProvider } from '@hilabs-react-ui-components/theme'
import { HelmetProvider } from 'react-helmet-async'
import { Provider as ReduxProvider } from 'react-redux'
import { RouterProvider } from 'react-router-dom'
import { LicenseInfo } from '@mui/x-license-pro'
import SnackbarProvider from './components/Snackbar/SnackbarProvider'
import { store } from './redux/store'
import { router } from './routes/routes'
import './index.css'

LicenseInfo.setLicenseKey(import.meta.env.VITE_MUI_X_LICENSE)

export default function App() {
  return (
    <ReduxProvider store={store}>
      <HilabsThemeProvider>
        <HelmetProvider>
          <SnackbarProvider>
            <RouterProvider router={router} />
          </SnackbarProvider>
        </HelmetProvider>
      </HilabsThemeProvider>
    </ReduxProvider>
  )
}
```

`HilabsThemeProvider` hard-locks `mode: 'light'` and ships MUI's `CssBaseline` internally — do not wrap a second `ThemeProvider`.

**Status token mapping** (extends `src/constants/statusMap.js` + `src/components/ExplorerCard/components/StatusChip.jsx` from the source repo). The MUI palette values come straight from the theme audit:

```js
// src/constants/dagStatusMap.js (new file in pipeline-status-ui)
import { alpha } from '@mui/material/styles'

// Six pipeline states. Color names map to theme.palette.*.main.
// `bg` is the alpha-tinted pill background, matching StatusChip convention.
export const DAG_STATUS_MAP = {
  running: {
    label: 'Running',
    palette: 'success',   // theme.palette.success.main = #22C55E
    icon: 'carbon:in-progress',
  },
  lagging: {
    label: 'Lagging',
    palette: 'warning',   // theme.palette.warning.main = #FFAB00
    icon: 'mdi:clock-alert-outline',
  },
  error: {
    label: 'Error',
    palette: 'error',     // theme.palette.error.main = #FF5630
    icon: 'charm:circle-cross',
  },
  idle: {
    palette: 'text',      // theme.palette.text.disabled = #919EAB (grey.500)
    label: 'Idle',
    icon: 'material-symbols:circle-outline',
  },
  paused: {
    palette: 'info',      // theme.palette.info.main = #00B8D9
    label: 'Paused',
    icon: 'mdi:pause-circle-outline',
  },
  backfilling: {
    palette: 'primary',   // theme.palette.primary.main = #2A6AF1
    label: 'Backfilling',
    icon: 'mdi:database-refresh-outline',
  },
}

export const getDagStatusStyle = (status, theme) => {
  const entry = DAG_STATUS_MAP[status] ?? DAG_STATUS_MAP.idle
  const color = entry.palette === 'text'
    ? theme.palette.text.disabled
    : theme.palette[entry.palette].main
  return {
    color,
    bgcolor: alpha(color, 0.15),
    icon: entry.icon,
    label: entry.label,
  }
}
```

**Visual radii** (carry forward exactly): borderRadius 8 base → cards 16, popovers 10, menu items 6. Dashed table row separators on `MuiTableCell` — keep them, they are the distinctive HiLabs tell.

---

## C. App shell

ASCII layout (mirrors `BaseLayout.jsx` shell tree from the source repo, dropped fat PDA-specific concerns):

```
+----------------------------------------------------------------------------------------+
|  (NO global top AppBar — match source convention. Each page has its own sticky        |
|   PageHeader. Env switcher + user menu live in the SideNav footer.)                   |
+--------+-------------------------------------------------------------------------------+
|        |  Page sticky header (HilabsBox sticky, py 1.5 px 2, shadow grey/16)          |
|        |  ┌────────────────────────────────────────────────────────────────────────┐  |
| SIDE   |  │ h5: "Datalake Pipeline"   [env: dev|stg|prod ▾]   ⟳ Refresh  ▶ Resume│  |
| NAV    |  │ Tabs: [Overview] [Bronze] [Silver] [Gold]            [⏱ 5s polling] │  |
|        |  └────────────────────────────────────────────────────────────────────────┘  |
| logo   |                                                                              |
|        |  +----------------------------------+ +--------------------------------+    |
| Pipe   |  | TopRowCards: 4 KPI tiles         | |                                |    |
|  line  |  | [Throughput] [Lag p95] [Errors]  | |  DRAWER (right-slide,          |    |
| Over   |  | [Last Iceberg snapshot age]      | |  HiLabsDrawer, 560px,          |    |
|  view  |  +----------------------------------+ |  opens on node click)          |    |
|        |                                       |                                |    |
| Sources|  +-----------------------------------+|  Tabs: [Batches][Errors]       |    |
|        |  |                                   ||         [Schema][Snapshots]    |    |
| Tables |  |                                   ||                                |    |
|        |  |       D A G   C A N V A S         ||  <MuiDataGridPro> for         |    |
| Snap   |  |       (@xyflow/react)             ||  batch history                |    |
|  shots |  |                                   ||                                |    |
|        |  |   producer → kafka.NPPES → bronze → silver → gold → trino           |    |
| Logs   |  |             kafka.DAC    →                                          |    |
|        |  |             kafka.OP     →                                          |    |
| Settngs|  |                                   ||  Footer: [Close] [View logs]  |    |
|        |  |   [MiniMap]    [Controls (+/-/⤺)] |+--------------------------------+    |
|        |  +-----------------------------------+                                      |
| Profile|                                                                              |
| Logout |                                                                              |
+--------+-------------------------------------------------------------------------------+
   ^                                ^                                  ^
   68.8px collapsed / 189.8px       Main: bg #F9FAFA, minHeight 100vh  Drawer overlays
   expanded  (BaseLayout.jsx        Outlet renders here                main; does NOT
   magic constants)                                                    push it
```

**SideNav contents** (flat list, NAVLINKS shape from `src/assets/data/sidebar.jsx`):

| screenId | label | iconify | route |
|---|---|---|---|
| `pipeline_overview` | Pipeline Overview | `mdi:graph-outline` | `/pipeline` |
| `sources` | Sources | `mdi:database-arrow-up-outline` | `/sources` |
| `tables` | Iceberg Tables | `mdi:table-large` | `/tables` |
| `snapshots` | Snapshots | `mdi:camera-outline` | `/snapshots` |
| `logs` | Logs | `mdi:text-box-outline` | `/logs` |
| `settings` | Settings | `mdi:cog-outline` | `/settings` |

The env switcher lives inside the page-level `PageHeader` (right-aligned `ChipDropdown`), **not** the sidebar — matches source convention where filters live in the page header, not the shell.

---

## D. DAG canvas

**Library: `@xyflow/react` v12 + `dagre` v0.8.5.** Justification (one line): zero existing graph-viz prior art in the source repo (verified — `react-flow`, `cytoscape`, `d3-force`, `mermaid` all absent), and React-18 native custom-node ergonomics let us drop our `HilabsBox`-based status cards straight into the canvas without templating.

**Node shape** — extend `src/components/StatsBox/StatsBox.jsx` (bold value + label + tooltip-icon pattern) into a `PipelineNode.jsx`. Each node visually shows:

- **Header row**: status pill (extends `StatusChip` from `ExplorerCard/components/StatusChip.jsx`) + node-type icon + label
- **Metrics row**: throughput (rows/sec), lag (sec)
- **Footer row**: last-event timestamp + (for Iceberg tables) `SnapshotChip` with truncated snapshot id

Node-type-specific footer:
- `producer` / `kafka_topic` — last offset
- `bronze_table` / `silver_table` / `gold_table` — Iceberg snapshot id + age
- `trino` — last query timestamp

**Edge shape**:
- **Solid** stroke when idle or healthy
- **Animated dashed** when actively streaming (`animated: true` prop; for the "packet flying" effect, layer a `<motion.circle>` along the SVG path using `framer-motion` `useTransform` + `getPointAtLength()`)
- **Thickness** = scaled log10 of `rowsPerSec` (1–4 px), capped
- **Color** = inherits node downstream status (so a lagging silver→gold edge shows amber)

**Layout** — `dagre` with `rankdir: 'LR'`, `ranksep: 80`, `nodesep: 40`. Three sources (NPPES, DAC, OpenPayments) stack as parallel swimlanes on the left, all converge into `bronze-ingestor`, which fans into per-domain Bronze tables, then Silver, then Gold, terminating at Trino. Layout is computed once when topology arrives and cached — never recomputed on status-tick (only metrics/status fields mutate, never positions).

```
                            +------- bronze.nppes ---+
producer-svc → kafka.NPPES ─┤                        ├→ silver.nppes ──┐
                            +------------------------+                 │
                                                                       │
                            +------- bronze.dac -----+                 │
producer-svc → kafka.DAC ───┤                        ├→ silver.dac ────┼→ gold.provider → trino
                            +------------------------+                 │
                                                                       │
                            +-------- bronze.op -----+                 │
producer-svc → kafka.OP ────┤                        ├→ silver.op ─────┘
                            +------------------------+
```

**Push data shape** (single source of truth — `/status` and `/stream` both emit this exact node/edge envelope):

```json
{
  "nodes": [
    {
      "id": "kafka.nppes",
      "type": "kafka_topic",
      "label": "kafka.nppes",
      "status": "running",
      "rowsPerSec": 412.5,
      "lagSec": 1.3,
      "lastEventTs": "2026-06-04T18:42:11.044Z",
      "snapshotId": null,
      "extra": { "partitionCount": 6, "consumerLagMessages": 87 }
    },
    {
      "id": "gold.provider",
      "type": "gold_table",
      "label": "gold.provider",
      "status": "running",
      "rowsPerSec": 388.1,
      "lagSec": 4.0,
      "lastEventTs": "2026-06-04T18:42:09.700Z",
      "snapshotId": "8a7f1e02-4b9c-4d3a-9e11-2b5f0c6a1d77",
      "extra": { "snapshotCount": 1284, "tableSizeBytes": 4.21e10 }
    }
  ],
  "edges": [
    {
      "id": "edge:silver.nppes->gold.provider",
      "source": "silver.nppes",
      "target": "gold.provider",
      "status": "running",
      "rowsPerSec": 132.0,
      "lagSec": 2.1
    }
  ]
}
```

Node `type` enum: `producer | kafka_topic | bronze_ingestor | bronze_table | silver_transformer | silver_table | gold_transformer | gold_table | trino`. Status enum: `running | lagging | error | idle | paused | backfilling` (matches `DAG_STATUS_MAP`).

---

## E. Node status card

ASCII mock of one node (renders inside `<PipelineNode>`, ~220 px × ~110 px, `customShadows.card`, `borderRadius: 16`):

```
┌──────────────────────────────────────────────┐
│ ◉ running    [mdi:table-large]  silver.nppes │  ← header: StatusChip + type icon + label
│                                              │
│  ↗ 412 rows/s        ⏱  lag 1.3 s            │  ← metrics row (IconText pattern)
│  ▁▂▃▅▇▆▄▃▁  (60s sparkline, Highcharts)      │  ← MetricSparkline (new component)
│                                              │
│  last event 2s ago                           │  ← caption row
│  snap 8a7f1e02…1d77   (SnapshotChip)         │  ← only for *_table nodes
└──────────────────────────────────────────────┘
        ↑                              ↑
        StatusChip from ExplorerCard   SnapshotChip = StatsLabel pattern
        (palette → green/amber/red)    with copy-on-click
```

Component composition: `HilabsBox` (HilabsStyled wrapper, mirrors `StatsBox` styling) → header `HilabsStack direction=row` with `StatusChip` + `HilabsIconify` + `HilabsTypography variant=subtitle2` → metrics `HilabsStack direction=row` of two `IconText` (`src/components/Atoms/IconText/IconText.jsx`) → `MetricSparkline` (new, thin Highcharts wrapper, 60-second rolling window kept client-side) → caption row with `SnapshotChip` (new, derived from `ZipStatus/StatusLabel` pill pattern).

When node is selected (clicked), wrap in a `boxShadow: 0 0 0 2px theme.palette.primary.main` outline.

---

## F. Drilldown drawer

Mounts `HiLabsDrawer` from `src/components/Drawer/HiLabsDrawer.jsx` (`anchor="right"`, `width: 560`). Inside, a `TabSection` from `src/components/Tabs/TabSection.jsx` with four tabs:

**1. Recent batches** — `<MuiDataGridPro>` reused verbatim from `src/components/MuiDataGridPro/MuiDataGridPro.jsx`. Columns:

| Column | Type | Renderer |
|---|---|---|
| `batchId` | string | mono-font |
| `startedAt` | datetime | localized |
| `durationMs` | number | "1.2s" format |
| `rowsIn` / `rowsOut` | number | thousands sep |
| `status` | enum | `StatusChip` (DAG palette) |
| `snapshotId` | string | `SnapshotChip` |

Server-side pagination/sort/filter — already supported by the wrapper. `pageSize: 25`, server-side via `useGetNodeBatchesQuery({ nodeId, page, pageSize, sortModel, filterModel })`.

**2. Errors** — `<StandardTable>` from `src/components/StandardTable/` (lighter weight; expandable rows for stack traces). Columns: `timestamp | severity | message | exception` with an expander row showing the full stack trace. Severity uses `DotText` from `src/components/Atoms/DotText/`. Time filter via `DateRangePicker` from `src/components/DateRangePicker/`.

**3. Schema** — `SchemaDiffViewer` (new component). Shows current Iceberg schema as a 2-column table (`field | type | nullable`) and the schema-evolution log below as a vertical timeline using MUI `Timeline` + `HilabsTimelineDot` (already used in `DotText`). Each entry: timestamp, change type (`add_column | drop_column | rename_column | type_promote`), field name, old/new type. `react-diff-viewer` is NOT pulled in — render side-by-side with `HilabsTypography` rows, color-coded with the palette `success.lighter` (additions) / `error.lighter` (drops). Match the `customShadows.card` look.

**4. Snapshots** — `<MuiDataGridPro>` again. Columns: `snapshotId | committedAt | operation (append/overwrite/delete) | addedFiles | removedFiles | totalRecords | parentSnapshotId`. Row selection drives a small Highcharts plot above showing snapshot growth-over-time (file count + total bytes, dual-axis line). Click a snapshot row → `Modal` (from `src/components/Modal/`) with the full manifest JSON.

Drawer footer (passed as `footer` prop to `HiLabsDrawer`): `[Close] [View in Trino] [Pause node] [Trigger backfill]` — three `HilabsButton` actions on the right. Pause/backfill open a `DeleteConfirmationModal`-style confirm using `src/components/Molecules/DeleteConfirmationModal/`.

---

## G. Real-time wire pattern

**Pick: RTK Query polling — `pollingInterval: 2000` ms on `/status`, `refetchOnFocus: true`, `refetchOnReconnect: true`. No WebSocket. No SSE in v1.**

Justification, directly grounded in the source repo:
- **Zero precedent for push channels** — `WebSocket`, `EventSource`, `socket.io`, `ws` are all absent from `mcheck-provider-web-ui-v2`. The team has never shipped one and would pay the full reconnect/ordering/auth-refresh tax on this feature.
- **RTK Query is the documented direction of travel** — only the two newest pages (`NetworkCompetitiveness`, `CustomizeReport`) use `createApi`. A brand-new app should match that pattern, not the legacy axios+thunks one.
- **One-line polling** with automatic pause-when-no-subscribers, automatic merge with manual `refetch()`. Compared to building a `setInterval` + cleanup + abort-controller dance (which is also absent from the repo — the only `setInterval`s are session-expiry timers).
- **Existing toast vocabulary (`showToast.js`) handles state-change notifications** — when polling sees `running → error`, fire `showToast({ type: 'error', message: 'Pipeline silver.nppes failed', component: <GoToNode id="silver.nppes" /> })`, exactly mirroring `triggerTinViewDownload`. Don't toast on every poll — diff client-side.

If sub-second latency is needed later, revisit SSE (it's a one-endpoint server change) — but only after polling proves insufficient in prod.

**Setup snippet** (mirrors `src/pages/NetworkCompetitiveness/api/baseQuery.js`):

```js
// src/lib/api/baseQuery.js (new, mirrors NetworkCompetitiveness pattern)
import { doRequest } from './api'

export const pipelineBaseQuery = ({ baseUrl }) => async ({ url, method = 'GET', params, body }) => {
  try {
    const data = await doRequest[method.toLowerCase()](`${baseUrl}${url}`, { params, body })
    return { data }
  } catch (error) {
    return { error: { status: error?.response?.status, data: error?.response?.data } }
  }
}
```

```js
// src/lib/api/pipelineStatus.api.js
import { createApi } from '@reduxjs/toolkit/query/react'
import { pipelineBaseQuery } from './baseQuery'

export const pipelineApi = createApi({
  reducerPath: 'pipelineApi',
  baseQuery: pipelineBaseQuery({ baseUrl: '/api/v1/pipeline' }),
  tagTypes: ['Topology', 'Status', 'Batches', 'Errors'],
  keepUnusedDataFor: 60,
  endpoints: (build) => ({
    getTopology: build.query({
      query: () => ({ url: '/topology' }),
      providesTags: ['Topology'],
    }),
    getStatus: build.query({
      query: ({ env }) => ({ url: '/status', params: { env } }),
      providesTags: ['Status'],
    }),
    getNodeBatches: build.query({
      query: ({ nodeId, page = 0, pageSize = 25 }) => ({
        url: `/nodes/${nodeId}/batches`,
        params: { page, pageSize },
      }),
      providesTags: (r, e, { nodeId }) => [{ type: 'Batches', id: nodeId }],
    }),
    getNodeErrors: build.query({
      query: ({ nodeId, since }) => ({ url: `/nodes/${nodeId}/errors`, params: { since } }),
      providesTags: (r, e, { nodeId }) => [{ type: 'Errors', id: nodeId }],
    }),
    getNodeSchema: build.query({
      query: ({ nodeId }) => ({ url: `/nodes/${nodeId}/schema` }),
    }),
    getNodeSnapshots: build.query({
      query: ({ nodeId, page = 0, pageSize = 25 }) => ({
        url: `/nodes/${nodeId}/snapshots`,
        params: { page, pageSize },
      }),
    }),
    pauseNode: build.mutation({
      query: ({ nodeId }) => ({ url: `/nodes/${nodeId}/pause`, method: 'POST' }),
      invalidatesTags: ['Status'],
    }),
    triggerBackfill: build.mutation({
      query: ({ nodeId, from, to }) => ({
        url: `/nodes/${nodeId}/backfill`,
        method: 'POST',
        body: { from, to },
      }),
      invalidatesTags: ['Status'],
    }),
  }),
})

export const {
  useGetTopologyQuery,
  useGetStatusQuery,
  useGetNodeBatchesQuery,
  useGetNodeErrorsQuery,
  useGetNodeSchemaQuery,
  useGetNodeSnapshotsQuery,
  usePauseNodeMutation,
  useTriggerBackfillMutation,
} = pipelineApi
```

**Component usage** (the adaptive polling pattern — pause when everything terminal):

```jsx
// src/features/pipeline/usePipelineLive.js
export function usePipelineLive({ env }) {
  const { data: topology } = useGetTopologyQuery()
  const { data: status, refetch } = useGetStatusQuery({ env }, {
    pollingInterval: 2000,
    refetchOnFocus: true,
    refetchOnReconnect: true,
    skip: !env,
  })
  // diff against prev for transition-based toasts
  const prevStatusRef = useRef(null)
  useEffect(() => {
    if (!status) return
    if (prevStatusRef.current) diffAndToast(prevStatusRef.current, status)
    prevStatusRef.current = status
  }, [status])
  return { topology, status, refetch }
}
```

Register in `src/redux/store.js` mirroring the existing `.concat(customizeReportApi.middleware)` line, and add `[pipelineApi.reducerPath]: pipelineApi.reducer` to `rootReducer.js`.

---

## H. Backend API contract (`pipeline-status-api`, Java/Spring)

All paths under `/api/v1/pipeline`. JSON. Auth via the same bearer-token interceptor `doRequest` already adds.

### `GET /topology`

Static graph shape. Cache aggressively — only changes on deployments.

```json
{
  "nodes": [
    { "id": "producer.npi",       "type": "producer",            "label": "producer-svc", "downstream": ["kafka.nppes"] },
    { "id": "kafka.nppes",        "type": "kafka_topic",         "label": "kafka.nppes", "downstream": ["bronze.ingestor"] },
    { "id": "kafka.dac",          "type": "kafka_topic",         "label": "kafka.dac", "downstream": ["bronze.ingestor"] },
    { "id": "kafka.op",           "type": "kafka_topic",         "label": "kafka.op", "downstream": ["bronze.ingestor"] },
    { "id": "bronze.ingestor",    "type": "bronze_ingestor",     "label": "bronze-ingestor", "downstream": ["bronze.nppes","bronze.dac","bronze.op"] },
    { "id": "bronze.nppes",       "type": "bronze_table",        "label": "bronze.nppes", "icebergCatalog": "nessie", "downstream": ["silver.nppes"] },
    { "id": "silver.transformer", "type": "silver_transformer",  "label": "silver-transformer", "downstream": ["silver.nppes","silver.dac","silver.op"] },
    { "id": "silver.nppes",       "type": "silver_table",        "label": "silver.nppes", "downstream": ["gold.transformer"] },
    { "id": "gold.transformer",   "type": "gold_transformer",    "label": "gold-transformer", "downstream": ["gold.provider"] },
    { "id": "gold.provider",      "type": "gold_table",          "label": "gold.provider", "downstream": ["trino"] },
    { "id": "trino",              "type": "trino",               "label": "trino", "downstream": [] }
  ],
  "edges": [
    { "id": "e:producer.npi->kafka.nppes", "source": "producer.npi", "target": "kafka.nppes" }
  ],
  "schemaVersion": "2026.06.04",
  "generatedAt": "2026-06-04T17:00:00Z"
}
```

### `GET /status?env={dev|stg|prod}`

Latest status snapshot — polled every 2s. Cheap server-side (read from a Redis hash maintained by each service's metrics emitter).

```json
{
  "env": "prod",
  "asOf": "2026-06-04T18:42:11.500Z",
  "nodes": [
    {
      "id": "kafka.nppes",
      "status": "running",
      "rowsPerSec": 412.5,
      "lagSec": 1.3,
      "lastEventTs": "2026-06-04T18:42:11.044Z",
      "snapshotId": null,
      "errorCount24h": 0,
      "extra": { "partitionCount": 6, "consumerLagMessages": 87 }
    },
    {
      "id": "gold.provider",
      "status": "running",
      "rowsPerSec": 388.1,
      "lagSec": 4.0,
      "lastEventTs": "2026-06-04T18:42:09.700Z",
      "snapshotId": "8a7f1e02-4b9c-4d3a-9e11-2b5f0c6a1d77",
      "errorCount24h": 2,
      "extra": { "snapshotCount": 1284, "tableSizeBytes": 4.21e10, "fileCount": 8420 }
    }
  ],
  "edges": [
    {
      "id": "e:silver.nppes->gold.provider",
      "source": "silver.nppes",
      "target": "gold.provider",
      "status": "running",
      "rowsPerSec": 132.0,
      "lagSec": 2.1
    }
  ]
}
```

### `GET /nodes/{id}/batches?page=0&pageSize=25&sort=startedAt:desc&since=ISO8601`

Recent micro-batch history. Server-side paginated.

```json
{
  "page": 0,
  "pageSize": 25,
  "totalRows": 8421,
  "rows": [
    {
      "batchId": "b-2026060418400001",
      "nodeId": "silver.nppes",
      "startedAt": "2026-06-04T18:40:00.001Z",
      "completedAt": "2026-06-04T18:40:01.214Z",
      "durationMs": 1213,
      "status": "success",
      "rowsIn": 4120,
      "rowsOut": 4118,
      "rowsRejected": 2,
      "snapshotId": "8a7f1e02-4b9c-4d3a-9e11-2b5f0c6a1d77",
      "parentSnapshotId": "7c1d3b88-…",
      "operation": "append"
    }
  ]
}
```

### `GET /nodes/{id}/errors?since=ISO8601&page=0&pageSize=25`

```json
{
  "page": 0, "pageSize": 25, "totalRows": 3,
  "rows": [
    {
      "errorId": "e-9d8f…",
      "timestamp": "2026-06-04T17:55:11.020Z",
      "severity": "ERROR",
      "batchId": "b-2026060417550003",
      "message": "Schema mismatch: column `provider_taxonomy` expected STRING got ARRAY<STRING>",
      "exceptionClass": "org.apache.iceberg.exceptions.ValidationException",
      "stackTrace": "org.apache.iceberg.exceptions.ValidationException: …\n  at …"
    }
  ]
}
```

### `GET /nodes/{id}/schema`

```json
{
  "nodeId": "gold.provider",
  "currentSchema": {
    "schemaId": 14,
    "fields": [
      { "id": 1, "name": "npi", "type": "string", "nullable": false },
      { "id": 2, "name": "provider_first_name", "type": "string", "nullable": true }
    ]
  },
  "evolution": [
    {
      "schemaId": 14,
      "committedAt": "2026-05-30T12:00:00Z",
      "changes": [
        { "kind": "add_column", "field": "provider_credential", "type": "string" },
        { "kind": "type_promote", "field": "provider_npi_score", "oldType": "int", "newType": "long" }
      ]
    }
  ]
}
```

### `GET /nodes/{id}/snapshots?page=0&pageSize=25`

```json
{
  "page": 0, "pageSize": 25, "totalRows": 1284,
  "rows": [
    {
      "snapshotId": "8a7f1e02-4b9c-4d3a-9e11-2b5f0c6a1d77",
      "parentSnapshotId": "7c1d3b88-…",
      "committedAt": "2026-06-04T18:42:09.700Z",
      "operation": "append",
      "summary": {
        "addedFiles": 4,
        "addedRecords": 4118,
        "addedFilesSizeBytes": 1843200,
        "totalRecords": 24309821,
        "totalFiles": 8420
      }
    }
  ]
}
```

### `POST /nodes/{id}/pause` and `POST /nodes/{id}/backfill`

```jsonc
// pause request: empty body. response:
{ "nodeId": "silver.nppes", "status": "paused", "pausedAt": "2026-06-04T18:50:00Z" }

// backfill request:
{ "from": "2026-06-01T00:00:00Z", "to": "2026-06-02T00:00:00Z" }
// response:
{ "nodeId": "silver.nppes", "backfillJobId": "bf-9912", "status": "backfilling" }
```

### (Reserved, NOT in v1) `GET /stream` (SSE)

Documented but not implemented in v1. Future contract for completeness:
```
event: status-delta
data: { "nodeId": "silver.nppes", "status": "lagging", "rowsPerSec": 12.0, "lagSec": 84.2, "ts": "..." }
```

---

## I. Folder structure (new repo: `pipeline-status-ui`)

Mirrors `mcheck-provider-web-ui-v2/src/` conventions: PascalCase folders for components, hybrid `pages/` shims over `features/` real code, colocated `*.styled.jsx` + `*.helper.js`, PropTypes (no TSX).

```
pipeline-status-ui/
├── index.html
├── package.json
├── vite.config.js
└── src/
    ├── App.jsx                            ← HilabsThemeProvider + Redux + Snackbar + Router
    ├── index.jsx                          ← createRoot bootstrap + './index.css'
    ├── index.css                          ← copied from source repo (Satoshi !important)
    ├── assets/
    │   ├── fonts/Satoshi-Medium.woff2     ← copied verbatim
    │   └── data/sidebar.jsx               ← NAVLINKS for pipeline app (6 items)
    ├── components/
    │   ├── Atoms/
    │   │   ├── AppCircularProgress/       ← LIFT
    │   │   ├── DotText/                   ← LIFT
    │   │   ├── EmptyView/                 ← LIFT
    │   │   ├── FilledIcon/                ← LIFT
    │   │   ├── IconText/                  ← LIFT
    │   │   ├── LinearProgressBar/         ← LIFT
    │   │   ├── TextInfoStack/             ← LIFT
    │   │   ├── TooltipIcon/               ← LIFT
    │   │   ├── ValueChangeTicker/         ← LIFT
    │   │   └── SnapshotChip/              ← NEW (StatsLabel-style pill, copy-on-click)
    │   ├── Drawer/                        ← LIFT (HiLabsDrawer)
    │   ├── ExplorerCard/components/StatusChip.jsx ← LIFT + extend statusMapper
    │   ├── HTMLHead/                      ← LIFT
    │   ├── Menu/                          ← LIFT
    │   ├── Modal/                         ← LIFT
    │   ├── Molecules/
    │   │   ├── DeleteConfirmationModal/   ← LIFT
    │   │   └── StatusMenu/                ← LIFT
    │   ├── MuiDataGridPro/                ← LIFT verbatim
    │   ├── SideNav/                       ← LIFT (SideNav, LinkItem, DrawerHeader, DrawerFooter)
    │   ├── Skeleton/                      ← LIFT (Skeleton, TableSkeleton)
    │   ├── Snackbar/                      ← LIFT (SnackbarProvider)
    │   ├── StatsBox/                      ← LIFT
    │   ├── StatsLabel/                    ← LIFT
    │   ├── Tabs/                          ← LIFT (TabSection)
    │   ├── TopRowCards/                   ← LIFT
    │   ├── DateRangePicker/               ← LIFT
    │   ├── ChipDropdown/                  ← LIFT (env switcher)
    │   ├── ErrorBoundary/                 ← LIFT
    │   ├── SearchBar/                     ← LIFT
    │   ├── ZipStatus/                     ← LIFT (StatusLabel)
    │   └── Charts/
    │       ├── LineChart/                 ← LIFT (used in drilldown drawer)
    │       ├── SegmentedProgressBar/      ← LIFT
    │       └── MetricSparkline/           ← NEW (60s rolling Highcharts sparkline)
    ├── constants/
    │   ├── statusMap.js                   ← LIFT
    │   └── dagStatusMap.js                ← NEW (DAG_STATUS_MAP, getDagStatusStyle)
    ├── features/
    │   └── pipeline/
    │       ├── PipelineDashboard.jsx              ← top-level feature
    │       ├── PipelineDashboard.styles.jsx       ← styled wrappers
    │       ├── usePipelineLive.js                 ← polling + transition diff hook
    │       ├── canvas/
    │       │   ├── DAGCanvas.jsx                  ← NEW (@xyflow/react canvas)
    │       │   ├── layout.js                      ← NEW (dagre wrapper)
    │       │   ├── nodes/
    │       │   │   ├── PipelineNode.jsx           ← NEW (StatsBox-style card)
    │       │   │   ├── PipelineNode.styled.jsx
    │       │   │   └── nodeTypes.js               ← NEW (type → renderer map)
    │       │   └── edges/
    │       │       ├── AnimatedEdge.jsx           ← NEW (framer-motion packet)
    │       │       └── edgeTypes.js
    │       ├── drawer/
    │       │   ├── NodeDrawer.jsx                 ← NEW (4-tab drilldown)
    │       │   ├── BatchHistoryGrid.jsx           ← NEW (extends MuiDataGridPro)
    │       │   ├── ErrorsTab.jsx                  ← NEW (StandardTable + DateRangePicker)
    │       │   ├── SchemaDiffViewer.jsx           ← NEW
    │       │   └── SnapshotsTab.jsx               ← NEW
    │       └── header/
    │           └── PipelinePageHeader.jsx         ← NEW (sticky, mirrors source pattern)
    ├── hooks/
    │   ├── useRouter.js                   ← LIFT
    │   ├── usePathname.js                 ← LIFT
    │   └── useDebouncedValue.js           ← LIFT
    ├── layouts/
    │   ├── BaseLayout.jsx                 ← LIFT (strip PDA-specific filter/forecast/NA logic)
    │   └── index.js
    ├── lib/
    │   └── api/
    │       ├── api.js                     ← LIFT (doRequest)
    │       ├── baseQuery.js               ← NEW (RTK Query baseQuery wrapping doRequest)
    │       └── pipelineStatus.api.js      ← NEW (createApi with all endpoints from H)
    ├── pages/
    │   ├── Pipeline/PipelinePage.jsx      ← thin shim → features/pipeline/PipelineDashboard
    │   ├── Sources/SourcesPage.jsx
    │   ├── Tables/TablesPage.jsx
    │   ├── Snapshots/SnapshotsPage.jsx
    │   ├── Logs/LogsPage.jsx
    │   └── Settings/SettingsPage.jsx
    ├── redux/
    │   ├── store.js                       ← include pipelineApi.middleware
    │   └── rootReducer.js                 ← include pipelineApi.reducer
    ├── routes/
    │   ├── elements.jsx                   ← LIFT (Loadable HOC)
    │   ├── paths.js                       ← NEW (pipeline-specific routes)
    │   └── routes.jsx                     ← NEW (createBrowserRouter object form)
    └── utils/
        ├── showToast.js                   ← LIFT
        └── formatters.js                  ← NEW (rowsPerSec, lagSec, snapshotIdShort)
```

---

## J. Reuse vs build

### LIFT from `mcheck-provider-web-ui-v2` (copy verbatim, then trim)

| # | Source path | Use in pipeline-status-ui |
|---|---|---|
| 1 | `src/index.css` + `src/assets/fonts/Satoshi-Medium.woff2` | App-wide Satoshi typography |
| 2 | `src/layouts/BaseLayout.jsx` (lines 240–277 of the JSX shell) | Main shell; drop PDA selectors/popups |
| 3 | `src/components/SideNav/` (4 files: SideNav, LinkItem, DrawerHeader, DrawerFooter) + `src/assets/data/sidebar.jsx` | Left navigation, collapsed/expanded width logic |
| 4 | `src/routes/elements.jsx` (Loadable HOC) | Lazy-loaded routes |
| 5 | `src/lib/api/api.js` (doRequest + interceptors) | Axios layer that RTK baseQuery wraps |
| 6 | `src/utils/showToast.js` + `src/components/Snackbar/SnackbarProvider.jsx` | Toast on status transitions |
| 7 | `src/components/MuiDataGridPro/MuiDataGridPro.jsx` (+ `.styled.jsx`) | Batch history + Snapshots tables in drawer |
| 8 | `src/components/Drawer/HiLabsDrawer.jsx` | Right-side drilldown drawer |
| 9 | `src/components/Tabs/TabSection.jsx` (+ `TabSectionStyled.jsx`) | Drawer tabs (Batches/Errors/Schema/Snapshots) + page-level Bronze/Silver/Gold tabs |
| 10 | `src/components/ExplorerCard/components/StatusChip.jsx` + `src/constants/statusMap.js` | Pill renderer; extend `statusMapper` with DAG keys |
| 11 | `src/components/Molecules/StatusMenu/StatusMenu.jsx` | Per-node action menu (Pause/Resume/Backfill) |
| 12 | `src/components/TopRowCards/{TopRowCards,DashboardInfoCard}.jsx` + `src/components/StatsBox/StatsBox.jsx` | Page-level KPI strip (throughput / lag p95 / errors / snapshot age) |
| 13 | `src/components/Modal/Modal.jsx` | Confirm pause/backfill, snapshot manifest viewer |
| 14 | `src/components/Atoms/{TooltipIcon,IconText,DotText,LinearProgressBar,FilledIcon,EmptyView}/` | Building blocks for node cards + drawer rows |
| 15 | `src/components/Charts/LineChart/` + `src/components/Charts/SegmentedProgressBar/` | Snapshot-growth chart in drawer + Bronze/Silver/Gold relative-volume bar in header |

### BUILD NEW

| # | Component | Purpose | Built on |
|---|---|---|---|
| 1 | `DAGCanvas.jsx` | The xyflow canvas wrapper — registers nodeTypes/edgeTypes, hosts `<MiniMap>`/`<Controls>`/`<Background>`, holds viewport state | `@xyflow/react` v12 |
| 2 | `layout.js` | One-shot dagre LR layout that takes `{nodes, edges}` from `/topology` and returns positioned nodes | `dagre` v0.8.5 |
| 3 | `PipelineNode.jsx` (+ `nodeTypes.js`) | Custom React node — header (status pill + type icon + label) / metrics row / sparkline / caption (last event + snapshot chip) | Extends `StatsBox` pattern; uses lifted `StatusChip`, `IconText`, `MetricSparkline`, `SnapshotChip` |
| 4 | `AnimatedEdge.jsx` (+ `edgeTypes.js`) | Custom edge with marching-ants dashes when streaming, plus optional `<motion.circle>` packet traversing the path | xyflow custom edge + `framer-motion` (latent dep) |
| 5 | `MetricSparkline.jsx` | 60-second rolling rows/sec sparkline inside each node card | Highcharts (already in deps) |
| 6 | `SnapshotChip.jsx` | Tiny pill showing `snap 8a7f1e02…` with copy-on-click of full id | Extends `ZipStatus/StatusLabel` pattern |
| 7 | `dagStatusMap.js` (constants) | `DAG_STATUS_MAP` + `getDagStatusStyle(status, theme)` | New module |
| 8 | `BatchHistoryGrid.jsx` | Thin wrapper over `MuiDataGridPro` with the 7 batch columns + server-side hooks | Lifted `MuiDataGridPro` |
| 9 | `SchemaDiffViewer.jsx` | Current schema table + vertical evolution timeline (additions/drops color-coded with palette `success.lighter`/`error.lighter`) | MUI `Timeline` + `HilabsTimelineDot` |
| 10 | `NodeDrawer.jsx` | Composes `HiLabsDrawer` + `TabSection` + the 4 tab bodies + action footer | Lifted Drawer + TabSection |
| 11 | `PipelinePageHeader.jsx` | Sticky header (title + env `ChipDropdown` + Refresh button + tab strip + polling indicator); mirrors `src/features/dashboard/executive/components/PageHeader.jsx` shape | Lifted patterns |
| 12 | `usePipelineLive.js` | Wraps `useGetStatusQuery` with adaptive `pollingInterval` (2 s when any node non-terminal, 0 when all terminal/paused) and diffs prev/current for transition toasts | RTK Query hooks |
| 13 | `pipelineStatus.api.js` | `createApi` with all 8 endpoints from section H | RTK Query, mirrors `NetworkCompetitiveness/api/` |
| 14 | `baseQuery.js` | RTK Query baseQuery wrapping `doRequest` | Mirrors `pages/NetworkCompetitiveness/api/baseQuery.js` |
| 15 | Status-pill extension to `statusMapper` in `StatusChip.jsx` | Add `running/lagging/error/idle/paused/backfilling` keys to the existing mapper so `<StatusChip>` works without any new component | Edit lifted file |

**Explicitly NOT built:** WebSocket/SSE client (use polling), schema-diff with `react-diff-viewer` (render inline with HilabsTypography rows), custom DataGrid (`MuiDataGridPro` covers everything), custom chart library (Highcharts + xyflow cover everything), global TopBar (source convention — page-level sticky header instead).