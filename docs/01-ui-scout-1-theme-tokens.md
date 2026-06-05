# UI scout 1: theme-tokens

Both font stacks confirmed: `Satoshi` + `Roboto` + `Public Sans`. I have everything. Let me return the report.

---

# Theme & Design-Token Investigation: `mcheck-provider-web-ui-v2`

**Important up front:** this codebase has **two parallel design systems** wired in. The legacy MUI-based `HilabsThemeProvider` from `@hilabs-react-ui-components/theme` is the one actually wrapping the live app today. A newer `@hilabs/styles` + `@hilabs/ui` system exists in `node_modules` and there's a thin shim file (`src/newUI/NewThemeProvider.jsx`) that wraps it, but **nothing in `App.jsx`/`index.jsx`/routes mounts it** — it's staged for migration. To bootstrap a sibling app today, mirror the legacy one. The new one is documented at the bottom for forward-compat.

---

## 1. Theme provider setup

- Entry point: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/index.jsx` — renders `<App />` into `#root`. No provider here.
- Real provider mount: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/App.jsx` — the only theme provider actually in the runtime tree:

```jsx
import { HilabsThemeProvider } from '@hilabs-react-ui-components/theme'
// ...
<PersistGate ...>
  <HilabsThemeProvider>
    <HelmetProvider>
      <RouterProvider router={router} />
    </HelmetProvider>
  </HilabsThemeProvider>
</PersistGate>
```

`HilabsThemeProvider` is a closed black-box component — it takes no props and internally builds a MUI v5 theme via `createTheme({ palette: palette('light'), shadows: shadows('light'), customShadows: customShadows('light'), typography, shape: { borderRadius: 8 } })`, then merges in component overrides and renders MUI's `<ThemeProvider>` + `<CssBaseline>`. Source: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/node_modules/@hilabs-react-ui-components/theme/dist/index.mjs` (single-file bundle). It is hard-locked to `mode: 'light'` — no dark-mode toggle is exposed.

Staged-but-unused: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/newUI/NewThemeProvider.jsx` wraps `ThemeProvider` from `@hilabs/styles` + `HilabsProvider` from `@hilabs/ui`. Not imported anywhere outside its own file (grep shows zero callers).

---

## 2. Color palette (from `@hilabs-react-ui-components/theme` light-mode source)

**Grey ramp (the spine of the whole palette — referenced by text/background/action):**
| Token | Hex |
|---|---|
| `grey.0` | `#FFFFFF` |
| `grey.100` | `#F9FAFB` |
| `grey.200` | `#F4F6F8` (also `background.neutral`) |
| `grey.300` | `#DFE3E8` |
| `grey.400` | `#C4CDD5` |
| `grey.500` | `#919EAB` (base for `divider`, `action.*` via alpha) |
| `grey.600` | `#637381` (`text.secondary`, `action.active` light) |
| `grey.700` | `#454F5B` |
| `grey.800` | `#212B36` (`text.primary`) |
| `grey.900` | `#161C24` |

**Semantic colors (each has `lighter` / `light` / `main` / `dark` / `darker` / `contrastText`):**
| Role | lighter | light | main | dark | darker | contrastText |
|---|---|---|---|---|---|---|
| **primary** (brand blue) | `#f4f7fe` | `#EAF0FE` | **`#2A6AF1`** | `#D4E1FC` | `#94B4F8` | `#FFFFFF` |
| **secondary** (navy) | `#f5f7fa` | `#F5F7FA` | **`#00285A`** | `#E3E7EA` | `#6B829F` | `#FFFFFF` |
| **info** (cyan) | `#CAFDF5` | `#61F3F3` | **`#00B8D9`** | `#006C9C` | `#003768` | `#FFFFFF` |
| **success** (green) | `#D3FCD2` | `#77ED8B` | **`#22C55E`** | `#118D57` | `#065E49` | `#ffffff` |
| **warning** (amber) | `#FFF5CC` | `#FFD666` | **`#FFAB00`** | `#B76E00` | `#7A4100` | `#212B36` |
| **error** (red-orange) | `#FFE9D5` | `#FFAC82` | **`#FF5630`** | `#B71D18` | `#7A0916` | `#FFFFFF` |

Note `primary.dark` (`#D4E1FC`) is **lighter** than `primary.main` — the brand intentionally inverts the dark/darker convention. Do not "fix" this when mirroring.

**Backgrounds / text / action (light mode):**
- `background.paper` = `#FFFFFF`
- `background.default` = `#FFFFFF`
- `background.neutral` = `#F4F6F8` (table headers, hover bands, etc.)
- `text.primary` = `#212B36` (grey.800)
- `text.secondary` = `#637381` (grey.600)
- `text.disabled` = `#919EAB` (grey.500)
- `divider` = `alpha(#919EAB, 0.2)`
- `action.hover` = `alpha(#919EAB, 0.08)` · `action.selected` = `alpha(#919EAB, 0.16)` · `action.focus` = `alpha(#919EAB, 0.24)` · `action.disabledBackground` = `alpha(#919EAB, 0.24)` · `action.active` = `#637381`
- `common.black` = `#000000` · `common.white` = `#FFFFFF`

**Extra named palette swatches** (used for charts; full Material 50–900 ramps re-exported as-is): `red`, `green`, `amber`, `blue`, `orange`, `purple`. So `theme.palette.blue[500]` etc. are also available.

**Hard-coded brand color outside the theme:** `index.css` sets `html { background-color: #f9fafa; }` and `BaseLayout.jsx:271` paints the main content area `#F9FAFA` — that's the de-facto app-shell background and is one shade off from `grey.100` (`#F9FAFB`). Mirror it exactly.

---

## 3. Typography

- **Theme font family (legacy):** `'Public Sans, sans-serif'`
- **Actual rendered font (hard override):** `index.css` declares `@font-face { font-family: 'Satoshi'; src: url('./assets/fonts/Satoshi-Medium.woff2') }` and then `* { font-family: 'Satoshi' !important; }` — so the entire app renders in Satoshi regardless of what MUI's typography says. Public Sans is effectively dead string. The new `@hilabs/styles` system declares `"'Satoshi', 'Roboto', 'Public Sans', sans-serif"`.

**Weight tokens:**
- `fontWeightRegular: 400`
- `fontWeightMedium: 500`
- `fontWeightSemiBold: 600` (custom, augments MUI typings)
- `fontWeightBold: 700`

**Size + line-height scale** (rem values are computed as `value/16`; responsive bumps via media queries at 600 / 900 / 1200 px):
| Variant | base size | sm (≥600) | md (≥900) | lg (≥1200) | weight | line-height |
|---|---|---|---|---|---|---|
| h1 | 40px | 52 | 58 | **64** | 800 | 80/64 ≈ 1.25 |
| h2 | 32px | 40 | 44 | **48** | 800 | 64/48 ≈ 1.33 |
| h3 | 24px | 26 | 30 | **32** | 700 | 1.5 |
| h4 | 20px | 20 | 24 | **24** | 700 | 1.5 |
| h5 | 18px | 19 | 20 | **20** | 700 | 1.5 |
| h6 | 17px | 18 | 18 | **18** | 700 | 28/18 ≈ 1.55 |
| subtitle1 | 16px | – | – | – | 600 | 1.5 |
| subtitle2 | 14px | – | – | – | 600 | 22/14 ≈ 1.57 |
| body1 | 16px | – | – | – | 400 | 1.5 |
| body2 | 14px | – | – | – | 400 | 22/14 ≈ 1.57 |
| caption | 12px | – | – | – | 400 | 1.5 |
| overline | 12px | – | – | – | 700 | 1.5, `text-transform: uppercase` |
| button | 14px | – | – | – | 700 | 24/14 ≈ 1.71, `text-transform: unset` (no caps!) |

---

## 4. Spacing scale

**MUI default 8 px base** — confirmed: the theme passes no custom `spacing`, and component overrides use the standard multiplier (e.g. `o.spacing(3)` = 24 px, `o.spacing(.5)` = 4 px, `o.spacing(1.5)` = 12 px). Features routinely use `theme.spacing(0, 2)`, `theme.spacing(3)`, `theme.spacing(1)` etc.

---

## 5. Breakpoints

MUI defaults (the theme passes no `breakpoints` override): **xs: 0, sm: 600, md: 900, lg: 1200, xl: 1536**. The typography responsive bumps at 600/900/1200 confirm this.

(Side note: the unused new `@hilabs/styles` system uses different ones — `xs:0, sm:720, md:1280, lg:1440, xl:1920`. Stick with MUI defaults for the live app.)

---

## 6. Shape

`shape.borderRadius: 8` (literal, set in the createTheme call at the bottom of the theme bundle).

Component overrides routinely multiply this:
- `MuiCard.root` → `borderRadius: borderRadius * 2` = 16
- `MuiDialog.paper` → `borderRadius * 2` = 16
- `MuiAvatar.rounded` → `borderRadius * 1.5` = 12
- `MuiSkeleton.rounded` → `borderRadius * 2` = 16
- `MuiAutocomplete.paper` / popovers → `borderRadius * 1.25` = 10
- MenuItem → `borderRadius * 0.75` = 6

So the visual radius scale ends up roughly **6 / 8 / 10 / 12 / 16**.

---

## 7. Shadow scale

**Two parallel shadow systems**, both customized.

(a) **`theme.shadows` (the standard MUI 25-slot array)** — rebuilt with the brand grey instead of black. Formula:

```js
function createShadow(color) {
  const t = alpha(color, 0.2), e = alpha(color, 0.14), a = alpha(color, 0.12)
  return [/* 25 multi-layer strings using t/e/a */]
}
shadows('light')  // uses grey[500] = #919EAB
shadows('dark')   // uses common.black
```

So every `boxShadow: theme.shadows[N]` in the app is a soft *grey* tint, not the MUI-default black.

(b) **`theme.customShadows` (HiLabs extension)** — a flat object of named elevations, all alpha-grey:

| Key | Value (light mode, base = `alpha(grey[500], 0.16)`) |
|---|---|
| `z1` | `0 1px 2px 0 alpha(grey[500],.16)` |
| `z4` | `0 4px 8px 0 alpha(grey[500],.16)` |
| `z8` | `0 8px 16px 0 alpha(grey[500],.16)` |
| `z12` | `0 12px 24px -4px alpha(grey[500],.16)` |
| `z16` | `0 16px 32px -4px alpha(grey[500],.16)` |
| `z20` | `0 20px 40px -4px alpha(grey[500],.16)` |
| `z24` | `0 24px 48px 0 alpha(grey[500],.16)` |
| `card` | `0 0 2px 0 alpha(grey[500],.2), 0 12px 24px -4px alpha(grey[500],.12)` |
| `dropdown` | `0 0 2px 0 alpha(grey[500],.24), -20px 20px 40px -4px alpha(grey[500],.24)` |
| `dialog` | `-40px 40px 80px -8px alpha(common.black,.24)` |
| `primary` / `secondary` / `info` / `success` / `warning` / `error` | `0 8px 16px 0 alpha(<role>.main, .24)` (used by colored buttons on hover) |

Augments the MUI `Theme` interface with `customShadows: CustomShadowOptions` so `theme.customShadows.card` is fully typed.

**Conventional override seen in feature styles** (e.g. `Sanctions.styles.jsx:20,164`): `boxShadow: '0px 0px 32px 4px rgba(145, 158, 171, 0.16)'` — that's `alpha(#919EAB, 0.16)` again, an inline-typed `customShadows.card` cousin.

---

## 8. Non-MUI tokens / global CSS

`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/index.css`:

```css
@import 'react-querybuilder/dist/query-builder.css';

@font-face {
  font-family: 'Satoshi';
  src: url('./assets/fonts/Satoshi-Medium.woff2');
}

* {
  -webkit-font-smoothing: antialiased;
  -moz-osx-font-smoothing: grayscale;
  font-family: 'Satoshi' !important;   /* <-- overrides MUI typography */
}

code { font-family: source-code-pro, Menlo, Monaco, Consolas, 'Courier New', monospace; }
html { background-color: #f9fafa; }

::-webkit-scrollbar       { width: 8px; height: 8px; }
::-webkit-scrollbar-thumb { background: #a5a5a5; border-radius: 10px; }
::-webkit-scrollbar-thumb:hover { background: #787878; }
```

**There are no CSS custom-properties (`--var`) and no Sass variables in `src/`** — all design tokens live inside the JS theme object and are consumed via MUI's `sx`/`styled` and `theme.palette.*` references. `index.html` does **not** preload any fonts (the Satoshi woff2 is loaded lazily through `@font-face`).

**Custom component-default behaviors set on the theme** (worth knowing because they affect every screen):
- `MuiButton` default `color: 'inherit'`, `disableElevation: true`, `textTransform: 'unset'` (no caps).
- `MuiPaper` `elevation: 0` (no shadow by default).
- `MuiCard` boxShadow = `customShadows.card`, `borderRadius: 16`.
- `MuiTableCell.head` `backgroundColor: theme.palette.background.neutral` (= `#F4F6F8`) + `fontWeightSemiBold`; row borders `borderBottomStyle: 'dashed'`.
- `MuiAppBar` `color: 'transparent'`, no shadow.
- `MuiLink` `underline: 'hover'`.
- `MuiTabs` `textColor: 'inherit'`, `variant: 'scrollable'`; tab indicator = `theme.palette.text.primary` (not primary blue!).
- `MuiTab` `disableRipple: true`, `iconPosition: 'start'`, `fontWeight: fontWeightSemiBold` (600).
- `MuiAvatarGroup` `max: 4`.
- `MuiSkeleton` `animation: 'wave'`, `variant: 'rounded'`.
- `MuiAutocomplete/Select/NativeSelect` use a custom chevron-down SVG.
- DatePickers / time pickers use Iconify icons (`solar:calendar-mark-bold-duotone`, etc.) — requires `@hilabs-react-ui-components/icons`.

---

## 9. Files to mirror to bootstrap a sibling app with the same theme

Drop in the same dependency set, then mirror these files **verbatim**:

1. **`package.json`** — copy the exact versions of:
   - `@hilabs-react-ui-components/{theme,core,icons,layout,utils}` (theme is the only hard requirement; the others provide pre-themed components)
   - `@mui/material@^5.16.13`, `@mui/lab@^5.0.0-alpha.164`, `@mui/icons-material@^6.1.1`, `@mui/x-data-grid@^7.23.5`, `@mui/x-data-grid-pro`, `@mui/x-date-pickers@^6.20.2`
   - `@emotion/react@^11.14.0`, `@emotion/styled@^11.14.0`
   - `styled-components@^6.1.13` (only if you keep the `styled` from `@hilabs/styles` path; otherwise skip)
   - `react@18.2.0`, `react-dom@18.2.0`

2. **`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/App.jsx`** — at minimum the `<HilabsThemeProvider>` wrap and import line:
   ```jsx
   import { HilabsThemeProvider } from '@hilabs-react-ui-components/theme'
   // ...
   <HilabsThemeProvider>{children}</HilabsThemeProvider>
   ```

3. **`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/index.css`** — copy as-is (the font-face + the `*` override are load-bearing).

4. **`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/assets/fonts/Satoshi-Medium.woff2`** — copy the file (path referenced in `index.css`).

5. **`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/index.jsx`** — trivial; reproduce the `createRoot` + `<App />` pattern with `import './index.css'`.

6. **`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/index.html`** — fine as a template; nothing theme-specific in there.

7. (Optional, forward-compat) **`/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/newUI/NewThemeProvider.jsx`** plus deps `@hilabs/styles@^1.5.6`, `@hilabs/ui@^1.5.6`, `@hilabs/utils@^1.5.6` — only if the sibling app should be ready to flip to the new design system.

That's it — there is **no** local `theme/` directory, no `createTheme(...)` call, and nothing under `src/lib/` or `src/styles/` that defines or extends theme (verified: `src/lib/` contains only `api/`, and there is no `src/styles/` or `src/theme/`). All theming flows through the npm package.

---

## 10. Top 5 design conventions the team follows

1. **MUI v5 + `@mui/styled-engine-sc` (styled-components engine)**, consumed via per-feature `*.styles.jsx` files that export named `styled(HilabsBox)(...)` / `styled(HilabsTypography)(...)` components. Components use HiLabs wrappers (`HilabsBox`, `HilabsStack`, `HilabsTypography`) — not raw MUI `Box`/`Stack`. See `src/features/sanctions/Sanctions.styles.jsx` as the canonical pattern. Inline `sx` is used sparingly (mostly in layout shells like `BaseLayout.jsx`).
2. **Theme-token-first, but with frequent inline overrides for fine-tuned visuals.** Background/spacing/divider use `theme.palette.divider`, `theme.spacing(n)`, `theme.palette.grey[0]`. But card chrome (shadows, borders, exact hex like `#1A1A1A`, `#666`, `#f0f0f0`) gets hard-coded inline — the team trusts the grey ramp for layout, hard-codes for "designer hand-tuned" card aesthetics. (See `CompactCardRoot`, `CardValue`, `SubFieldsRoot` in `Sanctions.styles.jsx`.)
3. **Dense, table-heavy, light-mode-only dashboard aesthetic.** Mode is hard-coded `'light'` with no toggle; tables use `MuiTableCell.head` on `background.neutral` (`#F4F6F8`) with **dashed** row separators (`borderBottomStyle: 'dashed'`) — a distinctive HiLabs tell. Cards stack on a near-white app shell (`#F9FAFA`) with `customShadows.card` (multi-layer soft grey).
4. **Buttons & tabs are uppercase-free and ripple-free.** `textTransform: 'unset'` on buttons; `disableRipple: true` + `fontWeight: 600` on tabs; tab indicator uses `text.primary` not `primary.main` — so tabs read as quiet/typographic rather than colored.
5. **Color is reserved for status, not chrome.** Brand `primary` (`#2A6AF1` blue) and `secondary` (`#00285A` navy) appear in CTAs and accents, but most surfaces and headings sit on the grey ramp + `customShadows`. Success/warning/error/info follow the standard semantic mapping and use a consistent `lighter`/`light`/`main`/`dark`/`darker`/`contrastText` shape (so `palette[severity].lighter` works everywhere for soft backgrounds). Icons are sourced from Iconify (`solar:` and `eva:` packs) via `HilabsIconify`.

---

### Appendix: the unused new system in `@hilabs/styles`

If the sibling app is meant to leapfrog to the new design system instead, mirror `src/newUI/NewThemeProvider.jsx`. The new system is structurally different:
- Semantic token namespaces resolved via dotted paths: `bg.brand.primary.default`, `text.basics.default.tertiary`, `bg.status.success.dark`, etc.
- Different breakpoints: `{ xs:0, sm:720, md:1280, lg:1440, xl:1920 }`.
- Font stack: `'Satoshi', 'Roboto', 'Public Sans', sans-serif` (declared properly inside `MuiCssBaseline`, no `!important` hack needed).
- Custom variant vocabulary: buttons take `variant: 'contained'|'outlined'|'text'` + `color: 'primary'|'secondary'|'ai'|'attention'|'neutral'|'success'|'warning'|'error'` and sizes `lg`/`md`/`sm`. A `bg.brand.ai.*` family exists — there's a built-in "AI" accent color.
- Typography variants are dotted (`label3.semibold`, `body3/semibold`, `label4.semibold`) — not the MUI `h1`–`caption` vocabulary.
- Still `spacing: 8` MUI default.
- Brand primary still includes `#2a6af1` (appears in the bundle), so the brand blue is consistent across both systems.

But again: **the live app today is the legacy `@hilabs-react-ui-components/theme` system.** That's what a sibling app should match unless the explicit goal is to migrate forward.