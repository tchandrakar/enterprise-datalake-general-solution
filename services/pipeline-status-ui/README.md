# pipeline-status-ui

Control-plane web UI for the **HiLabs Datalake POC** (Bronze → Silver → Gold
streaming on Iceberg + MinIO, Trino SQL, Spark job control, Kafka inspection,
snapshot time-travel).

It is built as a small slice of the larger HiLabs design system used by
`mcheck-provider-web-ui-v2`, so it looks and feels like an mCheck app and
can be lifted into the broader portal later.

---

## Quick start (dev)

```bash
npm install
npm run dev          # http://localhost:5173, proxies /api → control-plane-api
```

The dev server proxies `/api/*` to `http://control-plane-api:8081` by default.
For local dev outside Docker, override with:

```bash
VITE_API_PROXY_TARGET=http://localhost:8081 npm run dev
```

## Build / Docker

```bash
npm run build                              # writes ./dist
docker build -t pipeline-status-ui:dev .   # multi-stage, ends on nginx:alpine
docker run --rm -p 8080:8080 pipeline-status-ui:dev
```

The runtime image is non-root, listens on `8080`, gzips, sets standard
security headers, and proxies `/api/*` to `http://control-plane-api:8081` so
the same compose network as the control-plane API just works.

## Env vars (build-time, Vite)

| Var | Default | Purpose |
| --- | --- | --- |
| `VITE_API_BASE` | `/api/v1` | Axios baseURL, also the RTK Query base. |
| `VITE_POLL_INTERVAL_MS` | `2000` | Fast poll cadence for `/status`, `/jobs`, `/kafka/topics`, batch + error tables in the drilldown. |
| `VITE_TOPOLOGY_POLL_MS` | `60000` | Cadence for `/topology` (rarely changes). |
| `VITE_APP_NAME` | `HiLabs Datalake POC` | Helmet `<title>` suffix. |
| `VITE_ENV_LABEL` | `LOCAL` | Pill in the SideNav footer (`LOCAL`/`DEV`/`STAGING`/`PROD`). |

## Pages

```
/              Overview      KPI tiles + recent activity + mini DAG
/pipeline      Pipeline DAG  React Flow + dagre LR + drilldown drawer
/tables        Tables        Bronze/Silver/Gold table list
/tables/:ns/:t Table detail  Schema, sample, snapshots
/query         SQL console   Trino, plain textarea (Monaco out of scope)
/jobs          Spark jobs    Start / Stop / Restart per job row
/kafka         Kafka         Topic list + peek panel + replay button
/snapshots     Snapshots     Time-travel browser (FOR VERSION AS OF …)
/settings      Settings      Read-only build-time + locked-arch config
```

## Source-pattern lineage

This UI deliberately mirrors `mcheck-provider-web-ui-v2`. The files copied or
adapted (and what changed):

| pipeline-status-ui path | Source path | Change |
| --- | --- | --- |
| `src/index.css` | `src/index.css` | Verbatim — minus the `react-querybuilder` import (not used here) and plus the `@xyflow/react/dist/style.css` import (used by the DAG canvas). |
| `src/assets/fonts/Satoshi-Medium.woff2` | same | Byte-for-byte copy. |
| `src/components/Snackbar/SnackbarProvider.jsx` | same | Verbatim (modulo eslint-disable comments). |
| `src/utils/showToast.js` | same | Verbatim. |
| `src/components/SideNav/*` | same | Drops the NIQ-specific `handleSetPrevScreenView` / `Route.NETWORK_ADEQUACY` branch — control plane has a flat route map. |
| `src/components/SideNav/DrawerFooter` | same | Drops the `UnsavedAlertPopup` (we have no form state to guard) and adds an env pill (LOCAL/DEV/STAGING/PROD). |
| `src/components/Drawer/*` | same | Verbatim (PropTypes added). |
| `src/components/Tabs/*` | same | Verbatim. |
| `src/components/MuiDataGridPro/*` | same | Drops the bulk-select header checkbox column (`showCheckBoxColumn`) — we never need it. Otherwise identical. |
| `src/layouts/BaseLayout.jsx` | same | Drops PDA-specific blocks: auth slice / permissions / NetworkAdequacy popups / SessionExpiryPopover / filter modals. Keeps the sidebar + content shell at full visual parity. |
| `src/components/Atoms/StatusChip` | `src/components/ExplorerCard/components/StatusChip.jsx` | Replaces the mCheck status mapper with Datalake DAG keys: `running / idle / lagging / error / paused / stopped / ok`. |
| `src/lib/api/api.js` | same | Trimmed `doRequest`: keeps axios + Bearer auth + interceptors, drops PDA-specific download-blob / arraybuffer / forced-redirect-to-maintenance branches. |
| `src/redux/store.js` | same | Stripped to just the RTK Query slice + a small UI slice — no redux-persist (we don't persist anything across reloads). |
| `src/routes/elements.jsx` | same | Same `Loadable` HOC pattern, inlined fallback to avoid pulling the whole `AppCircularProgress` atom. |
| `src/App.jsx` | same | Same provider tree (`SnackbarProvider > ReduxProvider > HilabsThemeProvider > HelmetProvider > RouterProvider`), minus Google Maps / x-license / PersistGate. |

New components specific to the control plane:

| Component | Purpose |
| --- | --- |
| `components/dag/PipelineNode.jsx` | One DAG card — icon + label + StatusChip + throughput / lag / row count + snapshot chip + 60s sparkline. |
| `components/dag/SnapshotChip.jsx` | Tiny chip showing a truncated Iceberg snapshot id; click copies the full id. |
| `components/dag/MetricSparkline.jsx` | Tiny Highcharts areaspline used inside `PipelineNode`. |
| `components/dag/DAGCanvas.jsx` | `@xyflow/react` + `dagre` LR layout; one `nodeTypes` entry per node kind (producer / kafka_topic / bronze_ingestor / bronze_table / silver_transformer / silver_table / gold_transformer / gold_table / trino) all backed by `PipelineNode`; edges animated when upstream status is running/lagging, coloured by status. |
| `components/dag/PipelineDrilldownDrawer.jsx` | `HiLabsDrawer` + `TabSection` with four tabs (recent batches, errors, schema, snapshots). |

## Data contract (control-plane-api)

RTK Query endpoints expect the control-plane-api to expose:

```
GET   /api/v1/topology                                    { nodes, edges }
GET   /api/v1/status                                      { nodes: [{id,status,…}] }
GET   /api/v1/nodes/{id}/batches?limit=                   { batches: [{batchId,rowsIn,rowsOut,…}] }
GET   /api/v1/nodes/{id}/errors?limit=                    { errors:  [{when,kind,message,batchId}] }
GET   /api/v1/nodes/{id}/metrics?metric=&window_seconds=  { points: [...] }

GET   /api/v1/tables?namespace=                           { tables: [...] }
GET   /api/v1/tables/{ns}/{t}                             { schema, mode, rowCount, sizeBytes,… }
GET   /api/v1/tables/{ns}/{t}/sample?limit=               { columns, rows }
GET   /api/v1/tables/{ns}/{t}/snapshots                   { snapshots: [...] }

POST  /api/v1/query                                       { columns, rows, elapsedMs, rowsScanned }

GET   /api/v1/jobs                                        { jobs: [...] }
POST  /api/v1/jobs/{id}/{start|stop|restart}              -> 202

POST  /api/v1/ingest/replay                               { … envelope }

GET   /api/v1/kafka/topics                                { topics: [...] }
GET   /api/v1/kafka/topics/{t}/peek?limit=                { messages: [...] }
```

All polling uses RTK Query `pollingInterval`. There is no SSE / websocket in
v1 — per spec, every endpoint returns the current snapshot per request.

## Tech

- React 18.2, Vite 5, MUI 5.16
- `@hilabs-react-ui-components` v3 (core / icons / theme / utils / layout) — the
  same versions used by `mcheck-provider-web-ui-v2`
- `@mui/x-data-grid-pro` v7.23 wrapped via `MuiDataGridPro`
- `@xyflow/react` v12 + `dagre` v0.8 for the DAG
- Redux Toolkit + RTK Query (polling)
- `notistack` for the global toast layer
- Highcharts for the per-node sparkline (already in use in the source repo)

PropTypes throughout — no TypeScript — to match the source convention.
