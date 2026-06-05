# UI scout 4: graph-and-dag-prior-art

Analysis is purely chart/list-based — no relationship graph. I have all the data I need. Let me give the final report.

---

## DAG / Graph Visualization Scout Report — `mcheck-provider-web-ui-v2`

### 1. Verdict — Does the app already have any node/edge DAG-style viz?

**No.** Zero true graph/DAG/network-topology visualizations exist anywhere in the codebase.

Files whose names contain "Graph", "Network", "Flow", "Pipeline", "DAG", etc. are all false positives:
- `src/features/dashboard/network/Network.jsx` — a tabular network dashboard. The "Graph" assets at `src/features/dashboard/network/Images/Graph.png` and `Graph (2).png` are **static PNG screenshots** (mockups), not live viz.
- `src/pages/NetworkAdequacy/*`, `src/pages/NetworkCompetitiveness/*`, `src/features/NetworkAdequacy*` — all use "Network" in the telecom/provider-network sense (healthcare provider network adequacy/competitiveness), backed by Highcharts + Google Maps + deck.gl heatmaps.
- `src/pages/NetworkAdequacy/NetworkAdequacyStateFlow.jsx` — entire file is commented out (dead code).
- `src/features/providerExplorer/ExplorerInfo/Analysis.jsx` — uses `react-circular-progressbar` + tabs/cards. No relationship graph.
- `src/tpv/modules/core/components/ClaimsAmountWaterfallComponent.jsx` — Highcharts waterfall, not a node/edge graph.

No imports of `react-flow`, `reactflow`, `@xyflow/*`, `dagre`, `cytoscape`, `vis-network`, `@nivo/*`, `d3-force`, `d3-hierarchy`, `graphlib`, `mermaid`, or `react-d3-graph` anywhere in `package.json` or `src/`.

### 2. Visualization libs in use today

| Library | Version | Where |
|---|---|---|
| `highcharts` + `highcharts-react-official` | 11.2.0 / 3.2.1 | Primary chart engine (`src/components/Charts/*`, NetworkIQ, NetworkCompetitiveness, TPV). Active modules: `map`, `heatmap`, `variable-pie`, `venn`, `stock-tools`, `annotations-advanced`, `drag-panes`, `full-screen`, `exporting`, `offline-exporting`, `export-data`, `price-indicator`. **No `sankey`, `networkgraph`, `dependency-wheel`, `treemap`, or `organization` modules installed.** |
| `@deck.gl/*` | 9.1.12 | Google-Maps overlays only (`src/pages/NetworkCompetitiveness/features/ExplorerPanel/MapPanel/components/DeckGLOverlay.jsx` and `MapPanel.helpers.js`). Standard map layers — no `GraphLayer`/`ArcLayer`/`LineLayer` graph usage detected. |
| `mapbox-gl`, `@vis.gl/react-google-maps`, `@react-google-maps/api` | latest | Geo maps. |
| `@mui/x-data-grid` / `material-react-table` | 7.x / 3.x | Tabular. |
| `react-circular-progressbar` | 2.1.0 | Score gauges in Provider Analysis. |
| `framer-motion` | 10.15.0 | **Installed but barely used** — only one call site: `useScroll` in `src/hooks/use-off-set-top.js`. No `motion.*`, `AnimatePresence`, `useAnimation`, `useMotionValue`, or `useTransform` anywhere. |

### 3. Recommended library for the DAG canvas

**`@xyflow/react` (React Flow v12)** — pin to `^12.4.0` (latest stable as of mid-2026).

Justification given this stack:
- **React 18.2 + Vite 5 + MUI 5/6 + Emotion + styled-components** — `@xyflow/react` is first-class React 18 with no peer-dep friction (deck.gl 9 is heavier and overkill for ~50–500 node business DAGs; cytoscape ships its own canvas renderer and doesn't play nicely with MUI for custom node cards; d3-force gives you a sim but zero UI ergonomics — interactions, minimap, panning, controls, edge routing all need building from scratch).
- **Custom node components are just React** — your DAG node-cards can reuse the existing `@hilabs-react-ui-components/core` `HilabsBox`/`HilabsTypography` + MUI primitives directly inside nodes. No SVG-templating layer like d3 or cytoscape forces on you.
- **Built-in tooling we'd otherwise rebuild**: `<MiniMap />`, `<Controls />`, `<Background />`, edge handles, multi-selection, marquee, viewport persistence, edge animation via simple `animated: true` prop.
- **Pairs with `dagre` or `elkjs` for auto-layout** — add `dagre@^0.8.5` (~12 KB gz) and use `getLayoutedElements` pattern for left-to-right or top-to-bottom DAG layouts. (We won't need `d3-hierarchy` since dagre handles arbitrary DAGs, not just trees.)
- **xyflow MIT license** — no Pro features required for our use case (DAG with custom cards + animated edges + minimap).
- Bundle: ~45 KB gz for `@xyflow/react` core, vs `cytoscape` (~120 KB gz core, more with extensions) or rolling our own on top of `d3-force` (~80 KB across d3-* packages plus all interaction code).

**Rejected alternatives:**
- `cytoscape` — best for very large graphs (10k+ nodes) and graph algorithms; overkill, and styling custom node *cards* (with MUI inside) is painful since it renders to canvas/SVG via its own template engine.
- `d3-force` / `d3-hierarchy` / `dagre` standalone — you get layout but you'd hand-build pan/zoom/selection/minimap. Not worth it for a product surface.
- `reactflow` (the old npm name pre-v12) — same project, just rebranded; new installs should use `@xyflow/react`.
- `mermaid` — declarative diagrams only, no custom React node cards, no rich interaction.

### 4. Framer-motion animation patterns already in the app

**Practically none.** Only one site:
- `src/hooks/use-off-set-top.js` — uses `useScroll` to fire a boolean when scrolled past a threshold. Not an animation pattern at all.

The animation idiom actually in use across the app is **MUI `sx`-prop CSS keyframes**:

| File | Pattern |
|---|---|
| `src/pages/NetworkCompetitiveness/features/ExplorerPanel/NCExplorerPanel.jsx:27` | `@keyframes fadeSlideIn` — `opacity 0→1` + `filter blur(4px)→blur(0)` on tab switch |
| `src/pages/NetworkCompetitiveness/components/Tabs.jsx:150` | Same `fadeSlideIn` |
| `src/pages/CustomizeReport/features/ContentPanel/ContentPanel.jsx:22` | Same `fadeSlideIn` |
| `src/pages/CustomizeReport/components/Tabs.jsx:150` | Same `fadeSlideIn` |
| `src/tpv/modules/core/components/HighlightsSection.jsx:279` | `@keyframes pulse` — opacity pulse for loading skeletons |

For our DAG "data flowing on edges" effect, we have two clean options:
1. **Use React Flow's built-in `animated: true` edge prop** — gives a dashed-line marching ants effect for free. Customize with `style: { strokeDasharray: ... }` and a CSS `@keyframes dashdraw` (one-liner, matches the existing `@keyframes` idiom in the codebase).
2. **Layer framer-motion `<motion.circle>` along an `<path>`** if we want a "packet" travelling along the edge — this is where finally putting framer-motion (already in deps) to work makes sense. Easy with `useTransform` + `getPointAtLength()`.

### 5. Sankey / dependency / tree visualizations that could inspire our DAG node-card design

**None exist in the codebase.** No sankey, networkgraph, dependency-wheel, treemap, or organization-chart usage anywhere (verified by grepping for the Highcharts module imports — only `venn` shows up from that family).

For visual inspiration to feed the design pass, draw from outside the repo. The existing card-design language to match is:
- `src/components/CollapsableCard/CollapsableCard.jsx` — collapsible card primitive
- `src/features/explorer/ProfileView/InfoCard.jsx` — info-card layout
- `src/features/dashboard/executive/SPSAnalysis/components/*` — Highcharts-driven cards
- `src/tpv/modules/core/components/HighlightsSection.jsx` — pulse skeleton + card grid pattern

These give a consistent rounded-12px-radius + `#1F2937` headers + light-gray (`#F3F4F6`) loading shell that our DAG node cards should match.

### 6. Concrete plan — what to add

```jsonc
// package.json additions
"@xyflow/react": "^12.4.0",      // ~45 KB gz, MIT, React 18 first-class
"dagre": "^0.8.5"                // ~12 KB gz, used for auto-layout of arbitrary DAGs
```

Plus stylesheet import once in app entry:
```js
import '@xyflow/react/dist/style.css'
```

**Why this combo:**
- `@xyflow/react` for the canvas, custom React node renderer, pan/zoom, minimap, controls, edge routing, interaction primitives.
- `dagre` for one-shot directional layout (`rankdir: 'LR'` or `'TB'`) computed once on data load, then handed to React Flow as `position` per node. Lightweight, no runtime simulation cost like d3-force.
- **Activate the latent `framer-motion`** for travelling-packet edge animations (`<motion.circle>` along SVG `<path>`) — re-justifies the existing dependency.
- For initial state animation (nodes fading in on mount), reuse the existing `fadeSlideIn` `@keyframes` idiom so it visually matches the rest of the app.

**Suggested file location for the new feature** (consistent with existing convention):
`src/features/<dagFeatureName>/` with the React Flow canvas as `Canvas.jsx`, custom nodes under `nodes/`, dagre layout helper as `layout.js`, animated edge as `edges/AnimatedEdge.jsx`.

**No need to add:** `cytoscape`, `d3-force`, `d3-hierarchy`, `mermaid`, `@nivo/network`, `vis-network`, `react-d3-graph`, or any Highcharts graph module — `@xyflow/react` + `dagre` covers the use case completely with the smallest footprint and the most idiomatic fit for this React/MUI/Vite stack.