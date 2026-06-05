# UI scout 5: component-catalog

I have full coverage now. Here is the catalog.

---

# Component Library Catalog — `src/components/`

## 1. Flat list — path | component name | purpose | relevance

| Path | Component | Purpose | DAG-UI Relevance |
|---|---|---|---|
| `Atoms/AppCircularProgress/` | `AppCircularProgress` | Centered `HilabsProgress` spinner for loading states. | MEDIUM |
| `Atoms/DotText/` | `DotText` | Colored `HilabsTimelineDot` + ellipsified text label — legend/swatch row. | **HIGH** |
| `Atoms/EmptyView/` | `EmptyView` | Centered icon + "No Data" message for empty panels. | MEDIUM |
| `Atoms/FilledIcon/` | `FilledIcon` | Circular badge with iconify icon + alpha-tinted bg. | **HIGH** |
| `Atoms/IconText/` | `IconText` | Iconify icon + caption text, colored together (up/down deltas). | MEDIUM |
| `Atoms/LegendTable/` | `LegendTable`, `LegendRow` | Toggle-able color/label/value list for chart legends. | MEDIUM |
| `Atoms/LinearProgressBar/` | `LinearProgressBar` | MUI `LinearProgress` + filled/outlined dot labels. | **HIGH** |
| `Atoms/TextInfoStack/` | `TextInfoStack` | Icon + label + value + delta ticker (KPI tile insides). | **HIGH** |
| `Atoms/TooltipIcon/` | `TooltipIcon` | Info icon (or custom child) wrapped in a styled `HilabsTooltip`. | **HIGH** |
| `Atoms/ValidateHOC/` | `ValidateHOC` | HOC for input validation; non-visual. | LOW |
| `Atoms/ValueChangeTicker/` | `ValueChangeTicker` | Up/down arrow + signed percent (delta indicator). | **HIGH** |
| `Atoms/DatePicker.jsx` | `DatePicker` | Stub date input. | LOW |
| `Molecules/DeleteConfirmationModal/` | `DeleteConfirmationModal` | Title + body + Cancel/Delete dialog (wraps `Modal`). | MEDIUM |
| `Molecules/HasAccess/` | `HasAccess` | RBAC gate component. | LOW |
| `Molecules/StatusMenu/` | `StatusMenu` | **Colored status button with dropdown of statuses**; reads from global `statusList` + `STATUS_MAP`. | **HIGH (gold)** |
| `Accordian/` | `Accordian` | Collapsible card with icon + title + chevron + body. | **HIGH** |
| `AppPagination/` | `AppPagination` | Pagination + page-size select. | MEDIUM |
| `ArrayRenderer/` | `ArrayRenderer` | Renders comma list with overflow handling. | LOW |
| `AutoCompleteWithInfiniteScroll/` | `AutoCompleteWithInfiniteScroll` | Async autocomplete with infinite scroll. | LOW |
| `Charts/AirsplineChart/` | `AirsplineChart` | Highcharts areaspline. | MEDIUM |
| `Charts/DonutChart/` | `DonutChart` | Highcharts donut. | MEDIUM |
| `Charts/GeoHeatMap/` | `GeoHeatMap` | US choropleth. | LOW |
| `Charts/HeatmapChart/` | `HeatmapChart` | Highcharts heatmap. | MEDIUM |
| `Charts/LineChart/` | `LineChart` | Highcharts line. | **HIGH** (lag-over-time, throughput) |
| `Charts/MarketStateHeatMap/` | `MarketStateHeatMap` | State-level health map. | LOW |
| `Charts/SegmentedProgressBar/` | `SegmentedProgressBar` | Stacked horizontal bar with multi-color segments. | **HIGH** (Bronze/Silver/Gold mix) |
| `Charts/SmallDonut/` | `SmallDonut` | Tiny donut used inside `TopRowCards`. | **HIGH** |
| `Charts/StackedBarChart/` | `StackedBarChart` | Highcharts stacked bar. | MEDIUM |
| `Charts/StackedColumnChart/` | `StackedColumnChart` | Highcharts stacked columns (records/batch/layer). | **HIGH** |
| `Charts/StockChart/` | `StockChart` | Highcharts stock w/ timeline. | MEDIUM |
| `ChipDropdown/` | `ChipDropdown` | **Colored chip pill that opens an option list** (status-like pill that mutates). | **HIGH (gold)** |
| `CollapsableCard/` | `CollapsableCard` | Card with checkbox + colored swatch + chip count + collapse body. | **HIGH** |
| `CustomComponents/UserUpload/` | `UserUpload` | User-upload widget. | LOW |
| `CustomDatePicker/` | `CustomDatePicker` | Themed single-date picker. | MEDIUM |
| `CustomDropdown/` | `CustomDropdown` | Plain styled select. | MEDIUM |
| `CustomInput/` | `CustomInput` | Labeled text field with icon + required mark + helper text. | MEDIUM |
| `CustomRadioGroup/` | `CustomRadioGroup` | Styled radio group. | LOW |
| `DateRangePicker/` | `DateRangePicker` | Popover w/ two calendars + shortcuts ("Last 7d" etc). | **HIGH** (time window for batch history) |
| `DebouncedTextField/` | `DebouncedTextField` | TextField with debounced onChange. | MEDIUM |
| `DownloadMenu/` | `DownloadMenu`, `DownloadModal`, `DownloadAuditLogModal`, `DownloadBatchFileModal` | Export-to-CSV/Excel menu + modal flow. | MEDIUM |
| `Drawer/` | `HiLabsDrawer`, `DrawerHeader` | **Right-side `Drawer` with title, close, body, footer**. | **HIGH (gold)** — drilldown panel |
| `dropdown/` | `Dropdown` | Multi/single-select with checkboxes + chip mode + footer item. | MEDIUM |
| `ErrorBoundary/` | `ErrorBoundary` | React error boundary. | MEDIUM |
| `errorFallback/` | `ErrorFallback`, `NotFound` | Fallback / 404 UI. | LOW |
| `ExplorerCard/` | `ExplorerCard`, `CardHeader`, `CardBody`, `StatusChip`, `DartStatusChip` | Provider record card (Redux-coupled). **`StatusChip` + `getStatusStyle` are gold**. | **HIGH (gold)** for `StatusChip` |
| `FileUpload/` | `FileUpload` | Drag-drop uploader. | LOW |
| `form/FormInput/` + `form/FormSelect/` | `FormInput`, `FormSelect` | Light form primitives. | MEDIUM |
| `hook-form/*` | `RHFTextField`, `RHFSelect`, `RHFCheckbox`, `RHFAutocomplete`, etc. | react-hook-form wrappers. | LOW |
| `HTMLHead/` | `HTMLHead` | Page `<title>` setter. | LOW |
| `LocationStats/` | `LocationStats` | Pre-baked location KPI block. | LOW |
| `logo/` | `Logo` | Logo SVG. | LOW |
| `MailDocumentation/` | `MailDocumentation` | Mail compose UI. | LOW |
| `Maps/*` | `Choropleth`, `HeatMap`, `MarkerMap`, … | US/County map layers. | LOW |
| `Menu/` | `CustomMenu` | LoadingButton + dropdown menu with optional search. | **HIGH** (action menus) |
| `Modal/` | `Dialog` (default export) | Themed `Dialog` w/ title, close, loading state. | **HIGH** |
| `Molecules/...` | (above) | | |
| `MReactTable/` | `MReactTable` | `material-react-table` wrapper w/ server-side paging + search. | MEDIUM |
| `MuiDataGridPro/` | `MuiDataGridPro`, `MuiDataGridProv2` | **`DataGridPro` wrapper** w/ custom checkbox col, server paging/sort/filter, debounce. | **HIGH (gold)** — batch history table |
| `MultiSelectFilter/` | `MultiSelectFilter` | Multi-select with apply/clear. | MEDIUM |
| `PageHeader/` | `ProfileHeader` | Top app bar with tab nav + filter button. | MEDIUM |
| `Popover/` | `BasicPopover` | Stub popover (Filter button + empty content). | LOW |
| `RendererComponents/PercentageRenderer/` | `PercentageRenderer` | Cell renderer for percent values. | LOW |
| `SearchBar/` | `SearchBar` | Debounced search input with clear button. | **HIGH** |
| `SearchMenu/` | (empty index) | n/a | LOW |
| `SearchableDropDown/` | `SearchableDropDown` | Searchable single-select. | MEDIUM |
| `SelectFilter/` | `SelectFilter` | Filter select with reset. | MEDIUM |
| `SessionExpiryPopover/` | `SessionExpiryPopover` | Idle warning popover. | LOW |
| `SideNav/` | `SideNav`, `LinkItem`, `DrawerHeader`, `DrawerFooter` | Left side navigation w/ collapsible groups. | **HIGH** (app shell) |
| `SimpleTab/` | `SimpleTabs` | Lightweight MUI `Tabs` + panels. | **HIGH** |
| `SimpleTable/` | `SimpleTable` | Styled `DataGridPremium` with row grouping. | MEDIUM |
| `Skeleton/` | `Skeleton`, `TableSkeleton` | Loading placeholders. | MEDIUM |
| `Snackbar/` | `SnackbarProvider` | Notistack provider w/ themed variants. | MEDIUM |
| `StandardTable/` | `StandardTable` | Generic table w/ sort, pagination, expandable rows. | MEDIUM |
| `StandardTableServer/` | `StandardTable` (server variant) | Server-side `StandardTable`. | MEDIUM |
| `StatsBox/` | `StatsBox` | **Small white card: bold value + label + info tooltip**. | **HIGH (gold)** — Bronze/Silver/Gold tile |
| `StatsLabel/` | `StatsLabel` | Tight value + small uppercase label stack. | **HIGH** |
| `Tabs/` | `TabSection` | `TabContext` + `HilabsTabs` + styled panel + header actions slot. | **HIGH (gold)** |
| `TopRowCards/` | `TopRowCards`, `DashboardInfoCard` | **Row of dashboard KPI cards** w/ icon, value, delta, info-tip, loading. | **HIGH (gold)** |
| `UnsavedChangesAlert/` | `UnsavedAlertPopup` | Confirm leave page. | LOW |
| `UploadFileModal/` | `UploadFileModal` | Upload modal. | LOW |
| `Watermark/` | `Watermark` | Diagonal watermark text. | LOW |
| `ZipStatus/` | `StatusLabel` | **Tiny inline status pill: bg-tint + colored label** (Included/Excluded). | **HIGH (gold)** |
| `compositeComponents/HighPriorityFilter/` | `HighPriorityFilter` | Domain-specific filter. | LOW |

---

## 2. Top 10 components I MUST reuse for the Datalake POC UI

| # | Path | Why |
|---|---|---|
| 1 | `src/components/ExplorerCard/components/StatusChip.jsx` | Ready-made status pill with `getStatusStyle(label)` → maps `success/info/warning/error` → color + iconify icon (`check-circle`, `info-outline`, `circle-cross`). Wire `running`→success, `idle`→info, `lagging`→warning, `error`→error and we're done. The exported `statusMapper` is the right place to add `running`, `idle`, `lagging`. |
| 2 | `src/components/Molecules/StatusMenu/StatusMenu.jsx` + `src/constants/statusMap.js` | Dropdownable status button driven by `STATUS_MAP`. Either reuse `STATUS_MAP` directly for color tokens or add a `DAG_STATUS_MAP` alongside it. The pattern (`bgcolor` = alpha tint, `color` = solid) is the canonical "pill" style. |
| 3 | `src/components/ChipDropdown/ChipDropdown.jsx` | MUI `Chip` + Popper variant — even simpler than `StatusMenu`, great for "switch the visible filter" (e.g. layer, source). |
| 4 | `src/components/TopRowCards/{TopRowCards,DashboardInfoCard}.jsx` + `src/components/StatsBox/StatsBox.jsx` | The Bronze/Silver/Gold layer summary tiles. `TopRowCards` already accepts `{label, count, percentage, iconName, color, donutChartData, increasePercentage, decreasePercentage, infoText}` — exactly what we need for "Gold layer: 24.3M records, +3.1% vs yesterday". `StatsBox` is the lighter-weight alternative. |
| 5 | `src/components/Tabs/TabSection.jsx` (or `SimpleTab/index.jsx`) | Bronze ⇄ Silver ⇄ Gold tab switcher; `TabSection` already supports `headerActions` (perfect for "Refresh / Export" buttons in the tab bar). |
| 6 | `src/components/Drawer/HiLabsDrawer.jsx` | Right-side drilldown panel when a DAG node is clicked. Already takes `open`, `onClose`, `width`, `title`, `footer`, `children`. |
| 7 | `src/components/MuiDataGridPro/MuiDataGridPro.jsx` | The recent micro-batch history table. Already has server-side pagination + sort + filter, debounced search, custom checkbox column, themed `colDef` header — production-grade. |
| 8 | `src/components/Atoms/TooltipIcon/TooltipIcon.jsx` | Hover info on every stat ("This is the last micro-batch wall time", etc.). Pre-styled, accepts children. |
| 9 | `src/components/Modal/Modal.jsx` | Errors-detail / run-details dialog. Already supports title, close, `loading` skeleton, `maxWidth`. |
| 10 | `src/components/Atoms/LinearProgressBar/LinearProgressBar.jsx` + `src/components/Charts/SegmentedProgressBar/SegmentedProgressBar.jsx` | Per-DAG completion % (`LinearProgressBar`) and the layer-mix bar showing relative Bronze/Silver/Gold record counts (`SegmentedProgressBar`). |

**Honorable mentions (just outside the top 10 but very likely needed):**
- `src/components/Atoms/IconText/IconText.jsx` and `Atoms/ValueChangeTicker/ValueChangeTicker.jsx` — colored delta indicators (lag deltas, record-count deltas).
- `src/components/Menu/Menu.jsx` — action menu ("Trigger DAG", "View logs", "Pause").
- `src/components/DateRangePicker/DateRangePicker.jsx` — time-window selector for the batch history.
- `src/components/SearchBar/SearchBar.jsx` — search DAGs/sources.
- `src/components/Skeleton/Skeleton.jsx` + `TableSkeleton.jsx` — loading states.
- `src/components/Snackbar/SnackbarProvider.jsx` — toast for retry success / failures.
- `src/components/SideNav/SideNav.jsx` — app-shell side navigation.
- `src/components/Atoms/EmptyView/EmptyView.jsx` — empty-history placeholder.

---

## 3. Naming conventions

- **Folders are PascalCase** for components (`Atoms`, `Molecules`, `Drawer`, `Tabs`, `MuiDataGridPro`, `ExplorerCard`). A handful are camelCase / lowercase (`dropdown`, `form`, `hook-form`, `compositeComponents`, `errorFallback`, `logo`) — looks like older/leaf utilities and is the minority.
- **Atomic-design split**: `Atoms/` (`DotText`, `FilledIcon`, `IconText`, `TooltipIcon`, `LinearProgressBar`, etc.), `Molecules/` (`StatusMenu`, `DeleteConfirmationModal`, `HasAccess`), and `compositeComponents/` for cross-feature combinations. Most components live at the top level, though.
- **Files**: nearly always `<ComponentName>.jsx` plus a sibling `index.js` (or `index.jsx`) that re-exports default. Pure barrel pattern: `import Modal from './Modal'; export default Modal`.
- **Helpers** colocated as `<Name>.helper.js[x]` (e.g. `StatusMenu.helper.jsx`, `PageHeader.helper.js`, `ExplorerCard.helper.js`).
- **Styled sub-files** colocated as `<Name>.styled.jsx` or `<Name>Styled.jsx` (e.g. `MuiDataGridPro.styled.jsx`, `TabSectionStyled.jsx`, `SideNav.styled.jsx`).
- **No TypeScript** in this directory: 154 `.jsx`, 0 `.tsx`. Type contracts are via `PropTypes` (`prop-types` package) with `defaultProps` blocks on essentially every component. Plan accordingly — POC contributions should be JSX + PropTypes, not TSX.
- **Props naming**: `onX` for handlers (`onChange`, `onClose`, `onSelect`), `handleX` for some internal handler props (`handleSearchAction`, `handleModalClose`, `handleDataViewChange`), `xxxStyles` / `containerSx` for sx-style overrides, `xxxProps` for prop spreads. Loading state is the `loading` boolean, not `isLoading`. Booleans: `disabled`, `showX`, `noAction`, `selected`, `checked`.

## 4. Styling conventions

- **MUI v5 + Hilabs design-system wrappers** (`@hilabs-react-ui-components/core` re-exports MUI primitives as `HilabsBox`, `HilabsStack`, `HilabsTypography`, `HilabsButton`, `HilabsChip`, `HilabsTabs`, `HilabsTooltip`, `HilabsSelect`, `HilabsTable*`, `HilabsCard`, etc.). New components should follow suit and use `HilabsX` instead of raw `@mui/material` imports where available.
- **`sx={{ ... }}` is the dominant styling pattern** — 226 occurrences across `src/components/`. Use inline `sx` for one-offs.
- **For reusable styled wrappers** the codebase uses MUI's `styled` from `@mui/material/styles` (4 files: `MuiDataGridPro.styled.jsx`, `TabSectionStyled.jsx`, `SideNav.styled.jsx`, `Snackbar/SnackbarProvider.jsx`) **and** `HilabsStyled` from `@hilabs-react-ui-components/utils` (11 files, e.g. `Menu/Menu.jsx`, `Atoms/TooltipIcon/TooltipIcon.jsx`). Prefer `HilabsStyled` for new design-system components.
- **No `styled-components` and no raw `@emotion/styled` imports** in `src/components/`. Don't introduce either.
- **Color tokens** are inline hex literals (e.g. `#2A6AF1` primary blue, `#7AB82B` success green, `#ED8A12` warning orange, `#FF4D5E` / `#BE244F` error red, `#5A6ACF` info purple, `#1A1A1A` body text, `#333333` heading, `#666666` subtext, `#808080` caption, `#F6F7F8` background, `#FFFFFF` cards). Reuse these — there is no central theme file pulled in for these palettes.
- **`alpha(color, 0.x)` or `HilabsAlpha(color, 0.x)`** is the standard for tinted backgrounds behind chips/pills (used in `StatusChip`, `ChipDropdown`, `StatusMenu`, `FilledIcon`, `DartStatusChip`).
- **Icons**: `@hilabs-react-ui-components/icons` `<HilabsIconify icon="iconify-set:name" />` — Iconify packs (`mdi:`, `material-symbols:`, `eva:`, `ic:`, `carbon:`, `icon-park-solid:`, `mingcute:`). The DAG status pill icons we'll want: `material-symbols:check-circle-outline`, `mdi:clock-outline`, `material-symbols:info-outline`, `charm:circle-cross`, `carbon:in-progress`, `mdi:pause-circle-outline`.

## 5. Status/Badge/Pill/Indicator/Health components — gold

Five existing components match (no `Health*` or `Indicator*` exist, but there are five direct hits):

1. **`src/components/ExplorerCard/components/StatusChip.jsx`** — the cleanest reusable pill. Exports both `StatusChip` (React component) **and** `getStatusStyle(label)` + `statusMapper` lookup table. The status keyword map (`{ inaccurate: 'error', accurate: 'success', inconclusive: 'warning', failed: 'error', completed: 'success', pending: 'warning', … }`) is exactly the shape we need to extend with `{ running: 'success', idle: 'info', lagging: 'warning', error: 'error', backfilling: 'info' }`.
2. **`src/components/ExplorerCard/components/DartStatusChip.jsx`** — neutral grey label pill with tooltip on long text (good for source/DAG name tags).
3. **`src/components/Molecules/StatusMenu/StatusMenu.jsx`** — interactive variant: status pill button that opens a status-list dropdown (clicking lets a user re-tag a record). Reads `statusList` from `utils/helper.jsx` which itself is keyed off `src/constants/statusMap.js` — **`STATUS_MAP` is the centralized status-to-color/icon registry for the whole app** and should be the home for any new DAG statuses we add.
4. **`src/components/ZipStatus/ZipStatus.jsx`** — minimal pure pill (`StatusLabel` default export): tiny inline label with bg tint + colored text + bold weight. The simplest pattern for read-only status indicators in dense tables. Two-state today (`isIncluded` boolean → blue vs orange) but trivially generalizable.
5. **`src/components/ChipDropdown/ChipDropdown.jsx`** — MUI `Chip` styled as colored pill that opens a dropdown to switch value. Same use-case as `StatusMenu` but with the MUI Chip aesthetic (border-radius .5, alpha .15 bg, capitalized).

The single most important file to read end-to-end before starting the Datalake POC UI is **`src/constants/statusMap.js`** + **`src/components/ExplorerCard/components/StatusChip.jsx`** — together they give a complete, working status-pill system (color + icon + background tint + label) we just need to extend with DAG-flavored keys.