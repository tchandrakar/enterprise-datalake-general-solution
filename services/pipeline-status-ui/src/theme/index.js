// ============================================================================
// THEME — the single source of design tokens for the whole app.
// ============================================================================
//
// This rebuild uses @mui components DIRECTLY in pages + the app shell, so the
// theme is the primary skinning surface (no more page-level design-adapter
// indirection). The legacy `src/components/ui/*` adapter still exists and the
// React Flow DAG + feature components read from it — so this theme MUST keep the
// custom palette slots they depend on:
//
//   palette.brand.{blue,blueDark,green,amber,red,indigo,gray, ink,muted,border,
//                  borderSoft,surface,surfaceRaised,canvas,tooltip}
//   palette.status.<key> = { color, label }   (StatusPill + DAG node/edge tint)
//
// makeTheme(mode) builds a full light/dark theme by swapping the NEUTRAL ramp
// while keeping the BRAND accent ramp stable. ColorModeProvider
// (src/components/ui/ColorMode.jsx) owns the live mode + persists it; the
// top-bar toggle flips it. Dark is the default.

import { createTheme } from '@mui/material/styles'

// Brand accent ramp — stable across light/dark (the HiLabs brand colors).
const ACCENT = {
  blue: '#2A6AF1',
  blueDark: '#1E54C8',
  green: '#22B07D',
  amber: '#F0A41C',
  red: '#E5484D',
  indigo: '#5A6ACF',
  gray: '#9AA7BD',
}

// Neutral ramps — the ONLY thing that flips between modes.
const NEUTRAL_LIGHT = {
  ink: '#10151E', // primary text
  muted: '#5B6B82', // secondary text
  border: '#E6EAF1', // dividers / card outlines
  borderSoft: '#F0F3F8',
  surface: '#FFFFFF', // paper / cards
  surfaceRaised: '#FFFFFF', // hovered/raised surfaces
  canvas: '#F6F8FB', // app background
  tooltip: '#1A2230', // dark tooltip on light UI
}
const NEUTRAL_DARK = {
  ink: '#E8ECF4',
  muted: '#94A2BA',
  border: '#232B38',
  borderSoft: '#1B222D',
  surface: '#161B24',
  surfaceRaised: '#1C222D',
  canvas: '#0D1117',
  tooltip: '#1C222D',
}

// Semantic status tokens consumed by StatusPill + the DAG. Keyed by the
// normalized pipeline status vocabulary. Mode-independent (brand accents).
export const STATUS_TOKENS = {
  running: { color: ACCENT.green, label: 'Running' },
  ok: { color: ACCENT.green, label: 'OK' },
  healthy: { color: ACCENT.green, label: 'Healthy' },
  idle: { color: ACCENT.indigo, label: 'Idle' },
  paused: { color: ACCENT.amber, label: 'Paused' },
  lagging: { color: ACCENT.amber, label: 'Lagging' },
  degraded: { color: ACCENT.amber, label: 'Degraded' },
  warning: { color: ACCENT.amber, label: 'Warning' },
  error: { color: ACCENT.red, label: 'Error' },
  failed: { color: ACCENT.red, label: 'Failed' },
  down: { color: ACCENT.red, label: 'Down' },
  stopped: { color: ACCENT.gray, label: 'Stopped' },
  empty: { color: ACCENT.gray, label: 'Empty' },
  unknown: { color: ACCENT.gray, label: 'Unknown' },
}

export const COLOR_MODES = ['light', 'dark']

/** Build the MUI theme for a given color mode ('light' | 'dark'). */
export function makeTheme(mode = 'dark') {
  const isDark = mode === 'dark'
  const N = isDark ? NEUTRAL_DARK : NEUTRAL_LIGHT
  // Combined brand slot consumed by StatusPill + the React Flow DAG (which
  // reference theme.palette.brand.{blue,green,amber,red,indigo,gray,ink,surface,canvas,border,...}).
  const BRAND = { ...ACCENT, ...N }
  const onAccent = isDark ? '#0D1117' : '#FFFFFF'

  return createTheme({
    palette: {
      mode,
      primary: { main: ACCENT.blue, dark: ACCENT.blueDark, light: '#5B8BF5', contrastText: '#fff' },
      secondary: { main: ACCENT.indigo, contrastText: '#fff' },
      success: { main: ACCENT.green, contrastText: onAccent },
      warning: { main: ACCENT.amber, contrastText: onAccent },
      error: { main: ACCENT.red, contrastText: '#fff' },
      info: { main: ACCENT.indigo, contrastText: '#fff' },
      text: { primary: N.ink, secondary: N.muted },
      divider: N.border,
      background: { default: N.canvas, paper: N.surface },
      action: isDark
        ? {
            hover: 'rgba(255,255,255,0.05)',
            selected: 'rgba(42,106,241,0.16)',
            disabled: 'rgba(232,236,244,0.30)',
            disabledBackground: 'rgba(255,255,255,0.06)',
          }
        : {
            hover: 'rgba(16,21,30,0.035)',
            selected: 'rgba(42,106,241,0.08)',
          },
      // custom slots — read by the legacy adapter (StatusPill) + the React Flow DAG
      status: STATUS_TOKENS,
      brand: BRAND,
    },
    shape: { borderRadius: 10 },
    spacing: 8,
    typography: {
      fontFamily: [
        'Roboto',
        '-apple-system',
        'BlinkMacSystemFont',
        'Segoe UI',
        'Helvetica',
        'Arial',
        'sans-serif',
      ].join(','),
      fontSize: 13,
      h4: { fontWeight: 700, fontSize: '1.6rem', letterSpacing: '-0.01em' },
      h5: { fontWeight: 700, fontSize: '1.3rem', letterSpacing: '-0.01em' },
      h6: { fontWeight: 700, fontSize: '1.05rem', letterSpacing: '-0.005em' },
      subtitle1: { fontWeight: 600 },
      subtitle2: { fontWeight: 600 },
      overline: { fontWeight: 700, letterSpacing: '0.08em', fontSize: 10.5 },
      button: { textTransform: 'none', fontWeight: 600 },
    },
    components: {
      MuiPaper: {
        styleOverrides: { root: { backgroundImage: 'none' } },
      },
      MuiButton: {
        defaultProps: { disableElevation: true },
        styleOverrides: {
          root: { borderRadius: 9 },
          sizeSmall: { paddingTop: 4, paddingBottom: 4 },
        },
      },
      MuiCard: {
        defaultProps: { elevation: 0 },
        styleOverrides: {
          root: {
            border: `1px solid ${N.border}`,
            borderRadius: 12,
            backgroundColor: N.surface,
            backgroundImage: 'none',
          },
        },
      },
      MuiCardHeader: {
        styleOverrides: {
          root: {
            padding: '14px 18px',
            borderBottom: `1px solid ${N.border}`,
          },
          title: { fontSize: 14, fontWeight: 700, letterSpacing: '-0.005em' },
          subheader: { fontSize: 12, color: N.muted, marginTop: 2 },
          action: { marginTop: 0, marginRight: 0, alignSelf: 'center' },
        },
      },
      MuiCardContent: {
        styleOverrides: {
          root: { padding: 18, '&:last-child': { paddingBottom: 18 } },
        },
      },
      MuiChip: {
        styleOverrides: {
          root: { fontWeight: 600, borderRadius: 7 },
          sizeSmall: { height: 22, fontSize: 11.5 },
          outlined: { borderColor: N.border },
        },
      },
      MuiTooltip: {
        styleOverrides: {
          tooltip: {
            fontSize: 11,
            fontWeight: 500,
            backgroundColor: N.tooltip,
            borderRadius: 7,
            padding: '6px 9px',
            ...(isDark ? { border: `1px solid ${N.border}` } : {}),
          },
          arrow: { color: N.tooltip },
        },
      },
      MuiTextField: {
        defaultProps: { size: 'small' },
      },
      MuiOutlinedInput: {
        styleOverrides: {
          root: { borderRadius: 9 },
        },
      },
      MuiTableCell: {
        styleOverrides: {
          root: { borderColor: N.border, fontSize: 12.5 },
          head: {
            fontSize: 10.5,
            fontWeight: 700,
            letterSpacing: '0.05em',
            textTransform: 'uppercase',
            color: N.muted,
            backgroundColor: N.canvas,
          },
        },
      },
      MuiListItemButton: {
        styleOverrides: {
          root: { borderRadius: 9 },
        },
      },
      MuiDivider: {
        styleOverrides: { root: { borderColor: N.border } },
      },
    },
  })
}

// Back-compat default export: a dark theme instance. Live theming uses
// ColorModeProvider + makeTheme(mode); anything importing `theme` directly still
// gets a valid (dark) theme.
export const theme = makeTheme('dark')

export default theme
