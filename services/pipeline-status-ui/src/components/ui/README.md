# `src/components/ui` — the design-adapter barrel

This directory is **one of exactly two design-system layers** in the app (the
other is `src/theme/index.js`). It exists so the visual library can be swapped
later (plain MUI today → `@hilabs-react-ui-components/*` tomorrow) by editing
**only these two layers**, with zero changes in `src/pages`, `src/layouts`, or
`src/features`.

## The contract

1. **Pages, layouts, and feature components import design primitives ONLY from
   `src/components/ui`.** They must never `import … from '@mui/material'`,
   `@mui/icons-material`, `@emotion/*`, `@mui/x-data-grid`, `highcharts`, or any
   other design/visualization library directly.
2. **This barrel is the only place those libraries are imported.** Everything a
   page needs is re-exported here under an app-stable name.
3. **`src/theme/index.js` owns tokens** (palette, spacing, radius, status
   colors). Components here read tokens from the theme — they do not hard-code
   hex values.

The single allowed exceptions (documented, design-agnostic):

- `@xyflow/react` is imported inside `src/features/pipeline/*` because it is a
  graph-layout engine, not a design system. Its _visuals_ (node card, status
  colors) come from `ui` + `theme`.
- `react`, `react-router-dom`, `react-redux`, `@reduxjs/toolkit`, `axios`,
  `notistack`, `prop-types`, `dagre` are framework/data libraries, not design.

## What this barrel exports

### Re-exported MUI primitives (app-named)

`Box, Stack, Typography, Divider, Paper, Card, CardHeader, CardContent, Button,
IconButton, Chip, Tabs, Tab, Drawer, Tooltip, TextField, Select, MenuItem,
Switch, FormControlLabel, ToggleButton, ToggleButtonGroup, Autocomplete, Badge,
Dialog, DialogTitle, DialogContent, DialogActions, Alert, Skeleton, Grid,
CircularProgress, Table, TableHead, TableBody, TableRow, TableCell,
TableContainer, alpha, useTheme, styled, GlobalCssBaseline, ThemeProvider`.

### Icons

`Icon` (a single name→MUI-icon adapter) plus the named `Icons` map. Pages
reference icons by semantic name (`Icon name="pipeline"`), never by MUI import,
so the icon set can be reskinned centrally.

### App components (implemented with the primitives above)

- `StatusPill` — maps `running/idle/lagging/error/paused/…` → theme status
  colors.
- `PageHeader` — sticky page title + subtitle + actions slot.
- `MetricSparkline` — Highcharts 60s sparkline (the only Highcharts importer).
- `SnapshotChip` — click-to-copy Iceberg snapshot id chip.
- `DataGrid` — wraps `@mui/x-data-grid` (free/community) with app defaults.
- `EmptyState` / `ErrorState` / `LoadingState` — graceful non-crash placeholders
  used by every page so the app renders even when the control-plane API is down.
- `AppShell` pieces — `AppShellRoot, AppSidebar, AppSidebarItem, AppTopBar` used
  by `src/layouts/AppLayout.jsx`.

## To reskin to HiLabs

1. Reimplement the primitives + app components in this folder against
   `@hilabs-react-ui-components/*`.
2. Replace `src/theme/index.js` with a HiLabs `HilabsThemeProvider` (and map the
   status tokens).

Nothing in `src/pages` needs to change.
