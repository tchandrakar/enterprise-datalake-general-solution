# UI scout 3: live-data-patterns

Confirmed. No useInterval / useTimeout / polling hooks exist at all. The team uses `HilabsSkeleton` (per-tile loading), `HilabsProgress` (one circular spinner for whole-page), and `HilabsLinearProgress` (only as a progress *bar*, not an indeterminate loader). Now I have a complete picture. Let me write the final report.

# Live / Real-Time Data Patterns in `mcheck-provider-web-ui-v2`

## TL;DR

**There is no live/real-time UI in this codebase today.** No WebSocket, no SSE, no RTK Query `pollingInterval`, no `setInterval` background refresh. Every data view is "fetch once when filters change, plus an optional user-triggered refresh button." If you add pipeline-status UI, you'll be the first one introducing live updates — so pick a pattern the team can extend, not one they'll fight.

---

## 1. Data-fetching pattern

Two patterns, used in parallel:

**(a) Legacy axios + `createAsyncThunk` (dominant — ~95% of features).**
- Wrapper: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/lib/api/api.js` exposes a single `doRequest` object with `get/post/put/patch/delete` methods. Auth header is read from the Redux store on every call; 401/408/502/503/504 are intercepted globally (auto-logout, redirect to `/maintenance`).
- Each feature has a `slices/thunks/*.js` directory. Each thunk has a `.pending` (sets `loading=true`, empties tile data), `.fulfilled` (writes data + `loading=false`), `.rejected` (sets `error`) builder. Canonical example: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/user/slices/topRowCards/topRowCardCount.js`.
- Components dispatch the thunk inside a `useEffect` whose deps are filter values. Example: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/user/ProviderDirectory/UserProviderDirectory.jsx` lines 55–74 fires 5 thunks on filter change.

**(b) RTK Query — only on the two newest pages.**
- `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/pages/NetworkCompetitiveness/api/` and `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/pages/CustomizeReport/api/` — both created via `createApi` with a custom `baseQuery` that wraps `doRequest` and adds Zod schema validation (`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/pages/NetworkCompetitiveness/api/baseQuery.js`).
- Both set `keepUnusedDataFor: Infinity` — i.e. the cache is sticky on purpose. Endpoints are added via `injectEndpoints` per panel (`statsPanel.api.js`, `mapPanel.api.js`, `tablePanel.api.js`). Hooks are auto-generated (`useGetMetricsQuery`, `useGetSummaryPayersQuery`, etc.).
- **No polling, no `refetchOnFocus`, no `refetchOnReconnect`, no `refetchOnMountOrArgChange` anywhere.** Verified by grep across all of `src/`.

**Polling intervals: none.** The only `setInterval` calls in the whole codebase are: session-expiry token check every 10 s (`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/hooks/use-session-expiry-warning.js`), a countdown hook, a 1 s countdown hook, a quick-filter watcher in `QuickFilters.jsx`, and a screenshot helper. None for data refresh.

## 2. Push channels (WebSocket / SSE)

**None.** Grep for `WebSocket`, `EventSource`, `SSE`, `socket.io`, `sse-` across `src/` returned zero hits. `ws` / `socket.io-client` are not in `package.json`. This is the most important finding: **the team has never shipped a push channel.** If you bring one, you also bring the runbook for connection drops, reconnects, message ordering, etc.

## 3. Loading-state UX

Strong, consistent convention: **per-tile, in-place `HilabsSkeleton`**, not a page-level spinner. Every dashboard tile takes a `loading` prop and renders skeletons in the same shape as the loaded data.

- Reference shape: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/TopRowCards/DashboardInfoCard.jsx` — when `loading`, the icon is replaced with `<HilabsSkeleton variant="circular" width={32} height={32}/>` and the value with `<HilabsSkeleton variant="text" width={100}/>`.
- Table-shaped skeleton: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Skeleton/TableSkeleton.jsx` (renders N rows of `<Skeleton variant="text">` matching each column).
- Centered circular spinner for full-section loads: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Atoms/AppCircularProgress/AppCircularProgress.jsx` — used for first-load on a whole panel.
- `HilabsLinearProgress` is only used as a *determinate* bar (file-upload progress, completion %) — never as an indeterminate "something is happening" header strip. See `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Atoms/LinearProgressBar/LinearProgressBar.jsx`.

**Convention summary:** skeleton inside the tile while a single fetch is in flight. Spinner if and only if there's nothing to skeleton-ize (e.g. blank panel before first render). Linear bar only for known-percentage progress.

## 4. Status-indicator components

These already exist — reuse them, do not invent new ones.

- **Chip-style status (primary pattern):** `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/ExplorerCard/components/StatusChip.jsx`. Renders an MUI `<Chip>` with an icon + text. Has a baked-in `statusMapper` that maps strings like `failed`, `pending`, `completed`, `received`, `Not_started`, `affected`, `Unaffected`, `accurate`, `inaccurate`, etc. to one of four buckets (`success` → `#8BC633` check-circle, `info` → `#5A6ACF` plus-circle, `warning` → `#ED8A12` info-circle, `error` → `#BE244F` circle-cross). Optional translucent background (`showBgColor` uses `alpha(color, 0.15)`).
- **Download-center status chip (purpose-built for async jobs — closest to a pipeline status):** `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/downloadCenter/Table/Components/Status/StatusChip.jsx` plus its color map in `helper.js`. Maps `preparing` (#11A8C9 cyan), `ready for download` (#7AB82B green), `download failed` (#DB3A34 red), `size limit exceeded` (#ED8A12 amber), `upload finished` / `in progress` / `upload failed` / `not yet started` / `columns missing` / `invalid data`. **This is the pre-existing vocabulary for batch-job states.**
- **Dot + label (lightweight, no border):** `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Atoms/DotText/DotText.jsx` — uses MUI `HilabsTimelineDot` + caption text. Used for legend rows and tight table cells.
- **Status dropdown (chip that opens a menu to change status):** `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Molecules/StatusMenu/StatusMenu.jsx` — used on review-status cells; pass `noAction` to make it read-only.
- **Filled icon (round badge with translucent fill behind an icon):** `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Atoms/FilledIcon/FilledIcon.jsx`. Used as the leading glyph on tiles.
- **Avoid:** `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/ZipStatus/ZipStatus.jsx` is plain-MUI (Box + Typography), not Hilabs — it's a one-off for the zip-include indicator.

## 5. Notification pattern (notistack)

- Provider: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/Snackbar/SnackbarProvider.jsx` — wraps notistack's `SnackbarProvider`. `maxSnack=5`, `preventDuplicate`, `autoHideDuration=1000` (!), `anchorOrigin: { bottom, right }`, default variant `success`. Close button injected via `action`. Custom `info` variant restyled to blue (`#EAF0FE` bg, `#2A6AF1` fg).
- Helper: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/utils/showToast.js` — single function `showToast({ type, message, component, persist, anchorOrigin })` that wraps `enqueueSnackbar`. **Always use this, never call notistack directly.** Used in 286 places across the codebase.
- Variants used in practice: `success`, `error`, `info`, `warning`. The `component` prop lets you put a button in the toast — e.g. `triggerTinViewDownload` shows an info toast "Download might take a while. Go to downloads to view it later." with a `<GoToDownload navigate={navigate} />` action button. **This is the right model for pipeline-status events**: fire a toast when a job state changes, with a "Go to pipeline" action.

## 6. Refresh strategy

**Manual-only across the whole app.** Every dashboard re-fetches when a *user-controlled* dependency changes (filter selection, date range, page, sort), never on a clock. No data view auto-refreshes.

For the Download Center specifically (the closest existing analog to pipeline status, since it lists async backend jobs with `preparing` / `ready` / `failed` states):
- Refresh is a **per-row action button** that opens `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/downloadCenter/Table/Components/RefreshModal.jsx` — the user clicks "Refresh for latest run", picks "For All" or "For Me", and a `refresh()` action runs server-side. There's no auto-poll telling them the file is ready; they have to come back to the page and click again.
- Status chips in that table update only on a fresh fetch (filter change, date-range change, page change). If a job finishes while the user is staring at the page, the chip stays stale until they navigate away and back.

The user dashboard (`UserProviderDirectory.jsx`) re-runs five thunks whenever any of nine filter values change — that's the entire refresh story.

## 7. Sample code — canonical fetching pattern

This is the cleanest representative example. A dashboard page wires N thunks to a `useEffect` that watches filter state, and renders tiles that each consume their own `{ data, loading, error }` slice. From `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/anomalyTracker/Summary/Summary.jsx`:

```jsx
function Summary() {
  const dispatch = useDispatch()
  const { weekAnomalyTrend, summaryStats, anomalyBreakdown } = useSelector(
    state => state.anomalyTracker.summary
  )
  const filtersQuery = useSelector(state => state.filters.applied.query)
  const filters = useMemo(
    () => getAnomalyTrackerSummaryFilters(filtersQuery),
    [filtersQuery]
  )

  useEffect(() => {
    if (filters.market) {
      dispatch(fetchWeekAnomalyTrend())
      dispatch(fetchSummaryStats())
      dispatch(fetchAnomalyBreakdown())
    }
  }, [dispatch, filtersQuery, filters.market])

  return (
    <HilabsGrid container p={2} spacing={1.5}>
      <HilabsGrid item xs={12}><WeekAnomalyTrend data={weekAnomalyTrend} /></HilabsGrid>
      <HilabsGrid item xs={12}><SummaryStats data={summaryStats} /></HilabsGrid>
      <HilabsGrid item xs={12}><AnomalyBreakdown data={anomalyBreakdown} /></HilabsGrid>
    </HilabsGrid>
  )
}
```

Each thunk follows the shape in `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/anomalyTracker/slices/thunks/summaryStats.js` — `pending` empties data and sets loading=true on every slot the response will fill; `fulfilled` writes the data and sets loading=false; `rejected` sets `error`. Tile components read `data.loading` and render `HilabsSkeleton` placeholders when true.

## 8. Recommendation for pipeline-status UI

**Use RTK Query with `pollingInterval`. Do not introduce WebSocket or SSE yet.**

Reasons, in order:

1. **WebSocket/SSE has zero precedent here.** Adding one means: new dependency, new connection-lifecycle code, new failure modes (reconnect, missed messages, ordering), new backend contract, new infra concerns (sticky LBs, idle timeouts, auth refresh on long-lived connections). The team has no muscle memory for any of this. The first push-channel feature pays the full tax; you don't want that to be a status dashboard.
2. **RTK Query is the direction of travel.** The two newest pages (Network Competitiveness, Customize Report) are RTK Query. Pipeline status is a brand-new page, so it's free to follow the new pattern instead of the legacy axios+thunks one. You'll be writing the example everyone else copies.
3. **RTK Query polling is one line.** `useGetPipelineStatusQuery(args, { pollingInterval: 5000, refetchOnFocus: true, refetchOnReconnect: true })`. No custom `setInterval`, no cleanup bugs, automatic pause when no component subscribes, automatic merge with manual refetch. Compare with the alternative: a `useEffect` + `setInterval` + cleanup + an abort controller + a "don't poll while tab hidden" listener — that's the path people get wrong.
4. **Skeleton + Status chip vocabulary already exists for this exact use case.** Reuse `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/downloadCenter/Table/Components/Status/StatusChip.jsx` with the `STATUS_OBJ` color map (`preparing` / `in progress` / `upload finished` / `upload failed` / etc.) — the visual language for "async batch jobs" is already shipped. Just extend the map with any new pipeline states.
5. **Toast for state transitions, not pings.** When polling sees a job flip from `running` → `failed`, fire `showToast({ type: 'error', message: 'Pipeline X failed', component: <GoToPipeline ... />})`. This matches the existing pattern (`triggerTinViewDownload` does exactly this for downloads). Don't toast on every poll — only on state changes you detect client-side by diffing the previous response.

**Concrete shape to copy:**

```js
// pages/PipelineStatus/api/pipelineStatus.api.js
import { createApi } from '@reduxjs/toolkit/query/react'
import { doNARequestBaseQuery } from './baseQuery'   // reuse the existing wrapper

export const pipelineStatusApi = createApi({
  reducerPath: 'pipelineStatusApi',
  baseQuery: doNARequestBaseQuery({ baseUrl: '/api/v3/pipelines' }),
  tagTypes: ['PipelineRun'],
  endpoints: build => ({
    getPipelineRuns: build.query({
      query: ({ pipelineId }) => ({ url: `/runs`, method: 'GET', params: { pipelineId } }),
      providesTags: ['PipelineRun'],
    }),
  }),
})

export const { useGetPipelineRunsQuery } = pipelineStatusApi
```

Then in the component:

```jsx
const { data, isLoading, isFetching } = useGetPipelineRunsQuery(
  { pipelineId },
  {
    pollingInterval: isLiveTabActive ? 5000 : 0,   // 0 = paused
    refetchOnFocus: true,
    refetchOnReconnect: true,
  }
)
```

Suggested polling cadence: **5 s while a run is in `running` / `queued`, pause polling once everything terminal (`succeeded` / `failed` / `cancelled`).** Compute this client-side from `data` and pass either `5000` or `0` to `pollingInterval`. That keeps you cheap when nothing is happening and snappy when something is. Add a manual "Refresh" `HilabsIconButton` next to the page title (icon `humbleicons:refresh`, used by the Download Center) that calls the auto-generated `refetch()` — gives users a "right now" out for the moments polling feels too slow.

If you later need genuinely-instant updates (sub-second), revisit SSE then — but only after `pollingInterval` proves insufficient in production. Don't pre-optimize.

Register the new reducer + middleware in `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/redux/store.js` (line 33-34 is the existing pattern: `.concat(customizeReportApi.middleware).concat(networkCompetitivenessApi.middleware)` — just add `.concat(pipelineStatusApi.middleware)`) and in `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/redux/rootReducer.js` line 202-203 (`[pipelineStatusApi.reducerPath]: pipelineStatusApi.reducer`).