# UI scout 2: layout-shell

I now have a comprehensive picture. Here is the report.

---

# mcheck-provider-web-ui-v2 — Layout Shell + Navigation Report

## 1. App shell tree

The app uses **two top-level layouts** (`src/layouts/index.js` exports `DashboardLayout` + `AuthLayout`), but the **real main shell is `BaseLayout`** (`src/layouts/BaseLayout.jsx`). `DashboardLayout` is a thin Outlet-only stub and is **not actually wired into the router** — every authenticated route (`/dashboard`, `/explorer`, `/broker`, `/network-adequacy`, `/network-competitiveness`, `/network-forecast`, `/network-configuration`, `/customize-reports`, `*`) mounts `<AuthGuard><BaseLayout /></AuthGuard>` directly.

Shell tree (rendered by `BaseLayout`):
```
<HelmetProvider>
  <HilabsThemeProvider>           // @hilabs-react-ui-components/theme (Material UI v5 under the hood)
    <ReduxProvider>
      <SnackbarProvider>
        <RouterProvider>
          AuthGuard
            BaseLayout              // src/layouts/BaseLayout.jsx
              HilabsStack (root, horizontal)
                SideNav             // permanent left drawer, collapsible
                HilabsBox component="main"
                  paddingLeft: navOpen ? 189.8px : 68.8px
                  bg:#F9FAFA, minHeight:100vh
                  <Outlet />        // page renders here
              QueryLostConfirmation modal (conditional)
              NetworkAdequacyPopup
              UploadInitialFilePopup
              SessionExpiryPopover
```

There is **no separate top AppBar at the shell level** — each page renders its own sticky `PageHeader` inside the Outlet.

## 2. Sidebar

- **Component:** `src/components/SideNav/SideNav.jsx`, built on `HilabsDrawer` (`variant="permanent"`).
- **Three parts:** `DrawerHeader` (hamburger + brand text/image) → `LinkItem[]` (flex 1) → `DrawerFooter` (logo, Profile, Logout).
- **Collapsible / icon-only mode: yes.** Internal `open` state toggled by clicking the hamburger in `DrawerHeader`. State is mirrored upward via the `isOpen` callback so `BaseLayout` can adjust the main padding.
- **Widths (hard-coded in BaseLayout main padding):**
  - Collapsed (icon-only): main padding-left **68.8px**
  - Expanded: main padding-left **189.8px**
- **Nested menus: no.** Flat single-level list. `NAVLINKS` in `src/assets/data/sidebar.jsx` is a flat array; each item has `{label, screenId, Icon, activeRoute, href}`.
- **Active state:** `LinkItem` highlights when `active.startsWith(activeRoute)` — fills with `theme.palette.primary.main`, white text, blue box-shadow (`0px 8px 9px 2px #417EFF40`).
- **Permission filtering:** `BaseLayout` filters `NAVLINKS` against `state.staticData.permissions` (`isEnabled`-and-`screen`-match), with TPV Dashboard hard-allowed for Elixir client.
- **Item rendering:** every item is an icon (`HilabsIconify`, mostly Iconify `mdi`/`ic` packs) + label that appears only when `open`.

## 3. Top bar

**There is no global TopBar / AppBar in the shell.** No breadcrumbs, no global search, no notification bell, no user menu in a top bar — instead:
- User profile + logout live inside the `DrawerFooter` (bottom of the sidebar).
- Logo lives in the sidebar header + footer (small vs large variants based on collapsed state).
- Per-page actions (filters, tabs, download, mail-documentation) live in each page's own `PageHeader` (see e.g. `src/features/dashboard/executive/components/PageHeader.jsx`).

## 4. Page wrapper pattern

There is **no shared `<Page title actions>` wrapper**; instead every dashboard-style page implements its own *sticky in-page header* with a consistent shape:

```jsx
<HilabsBox sticky top:0 zIndex:10 bgcolor:white py={1.5} px={2}
           boxShadow="0px 4px 8px 4px rgb(145 158 171 / 16%)">
  <Row>
    <HilabsTypography variant="h5">{title}</HilabsTypography>
    <HilabsTabs ... />          {/* module tabs e.g. Provider / SPS */}
    <Row gap={2}>
      <MailDocumentation />
      <Filters />
      <LoadingButton startIcon=download>Download</LoadingButton>
    </Row>
  </Row>
  <AppliedFilterQuery />          {/* applied filter chips */}
</HilabsBox>
```

Pages also wrap in `<HTMLHead title="..." />` (react-helmet) for the tab title. Body content typically uses `HilabsBox` + grids of `CardWrapper` (white card, `padding theme.spacing(2)`, `borderRadius theme.spacing(0.5)` ≈ 4px).

## 5. Routing

- **react-router-dom v6** with `createBrowserRouter` + `<RouterProvider>` (declarative object form, not JSX route tree).
- **Lazy loading: yes.** `src/routes/elements.jsx` exports a `Loadable(Component)` HOC that wraps every page-level component in `Suspense` with `<AppCircularProgress height="100vh"/>` fallback. Every dashboard page (Executive, Admin, User, Dart, Downloads, Sanctions, AnomalyTracker, CustomizeReport, Broker, Profile, …) is `lazy(() => import(...))`. A few NA-flow components (`NetworkForecast`, `NetworkConfiguration`, `NetworkAdequacyContainer`, `NetworkCompetitiveness`) are imported eagerly.
- **Folder structure:** hybrid — `src/pages/<Area>/<PageName>.jsx` are thin "page" wrappers that pull from `src/features/<area>/...` where the real feature lives (slices, components, sub-pages). e.g. `pages/Dashboard/ExecutivePage.jsx` is a 14-line shim around `features/dashboard/executive/Executive.jsx`. This is feature-based with a routing layer on top.
- **Guards:** `AuthGuard` (auth-protected children) and `NAHealthGuard` (network-adequacy sub-tree).
- **Path constants:** `src/routes/paths.js` + `src/utils/const` (`Route` enum used inside route configs).
- **Route hooks:** `useActiveLink`, `usePathname`, `useRouter`, `useParams`, `useSearchParams` in `src/routes/hooks/`.

## 6. Visual density

Drawn from styled components — uses MUI's 8px spacing unit via `theme.spacing()`:

- **Sidebar inner padding:** `theme.spacing(2)` = 16px on `StyledContentWrapper`.
- **Sidebar nav items:** `padding theme.spacing(1)` = 8px, `marginTop theme.spacing(2)` = 16px between items, `borderRadius theme.spacing(0.6)` ≈ 4.8px.
- **Main content background:** `#F9FAFA`.
- **Cards** (`CardWrapper`): white bg, `padding theme.spacing(2)` = 16px, `borderRadius theme.spacing(0.5)` = 4px.
- **PageHeader:** `py={1.5} px={2}` (12px / 16px), sticky `top:0 zIndex:10`, shadow `0px 4px 8px 4px rgb(145 158 171 / 16%)`.
- **Action buttons:** small/compact, `borderRadius:4px`, with icon `startIcon`. Brand blue accent: `#002B7E` + active highlight `#417EFF`.
- **Typography:** `variant="h5"` for page title, `theme.spacing(1.5)` = 12px / `fontWeight:700` for nav labels.
- Overall density: **comfortable but compact** — 16px gutters, 4px radii, soft outer shadow, sans serifs from the Hilabs theme.

## 7. Code excerpts — main layout (BaseLayout.jsx)

The load-bearing render block (`src/layouts/BaseLayout.jsx` lines 240-294):

```jsx
return (
  <>
    <HTMLHead title="mCheck" />
    <HilabsStack>
      <SideNav
        isOpen={handleOpenChange}                          // bubble-up open state
        navigate={handleSidebarNavigation}                 // route w/ guards
        navLinks={newNavLinks}                             // permission-filtered
        active={pathname}
        brandLogo={{
          small: { imageProps: { src: LogoSmall } },
          large: { imageProps: { src: LogoLarge } },
        }}
        headerImage={{ src: SideNavHeaderImage, width: '125', height: 12 }}
        headerText="MCheck Provider"
        handleLogout={handleLogout}
        user={{ username: auth.user?.userName }}
      />
      <HilabsBox
        component="main"
        sx={{
          paddingLeft: navOpen ? '189.8px' : '68.8px',
          flexGrow: 1,
          backgroundColor: '#F9FAFA',
          minHeight: '100vh',
        }}
      >
        <Outlet />
      </HilabsBox>
    </HilabsStack>
    {filterConfirmationModal && (
      <QueryLostConfirmation
        open={filterConfirmationModal}
        handleClick={filterConfirmationModalClick}
        text={openConfirmationModal?.text}
      />
    )}
    <NetworkAdequacyPopup />
    <UploadInitialFilePopup />
    <SessionExpiryPopover
      onDismiss={() => {}}
      message="Your current login session will expire in less than 20 mins, we recommend to save your work."
    />
  </>
)
```

SideNav core (`src/components/SideNav/SideNav.jsx`, lines 50-80):

```jsx
return (
  <StyledHilabsDrawer open={open} variant="permanent">
    <StyledContentWrapper>
      <DrawerHeader
        headerImage={headerImage}
        headerText={headerText}
        open={open}
        toggleDrawer={handleDrawer}
      />
      <HilabsDivider text="" />
      <HilabsStack flex={1}>
        {navLinks.map(item => (
          <LinkItem
            active={active}
            handleClick={handleNavigation(item.href)}
            item={item}
            key={item.href}
            open={open}
          />
        ))}
      </HilabsStack>
      <DrawerFooter
        brandLogo={brandLogo}
        handleLogout={handleLogout}
        open={open}
        user={user}
      />
    </StyledContentWrapper>
  </StyledHilabsDrawer>
)
```

LinkItem active style (`src/components/SideNav/LinkItem/LinkItem.styled.jsx`):

```jsx
export const StyledIconWrapper = HilabsStyled(HilabsStack)(({ theme, active }) => ({
  width: '100%',
  marginTop: theme.spacing(2),
  borderRadius: theme.spacing(0.6),
  padding: theme.spacing(1),
  backgroundColor: active ? theme.palette.primary.main : 'transparent',
  color: active ? theme.palette.common.white : theme.palette.text.primary,
  boxShadow: active && '0px 8px 9px 2px #417EFF40',
  flexDirection: 'row',
  columnGap: theme.spacing(1.5),
  alignItems: 'center',
  transition: 'all ease-in-out 0.3s',
  '&:hover': { color: active ? theme.palette.common.white : theme.palette.primary.main },
}))
```

## 8. Reusable layout pieces to lift-and-shift for the Datalake POC UI

In priority order, with absolute paths:

1. **Whole SideNav module** — drop-in collapsible drawer with permission-filterable flat link list.
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/SideNav/SideNav.jsx`
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/SideNav/SideNav.styled.jsx`
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/SideNav/DrawerHeader/` (3 files)
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/SideNav/DrawerFooter/` (3 files, includes Profile + Logout pattern)
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/SideNav/LinkItem/` (3 files, active-route logic + styles)
   - Pair with: `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/assets/data/sidebar.jsx` (NAVLINKS data shape — copy and trim).

2. **BaseLayout shell skeleton** — Stack + permanent drawer + main `<Outlet/>` with collapsed/expanded padding math.
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/layouts/BaseLayout.jsx` (strip out PDA-specific filter-confirmation, forecast, NA popups; keep lines 240-277 verbatim).

3. **Lazy-load + Suspense pattern** — single 12-line HOC, very transferable.
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/routes/elements.jsx` (the `Loadable` wrapper).
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/routes/paths.js` (path constants pattern).
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/routes/routes.jsx` (createBrowserRouter object-form template).

4. **Per-page sticky PageHeader pattern** — title + tabs + actions + applied-filter strip. Copy the structure; rename the filter pieces.
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/executive/components/PageHeader.jsx`

5. **Auth layout for login screens** — split-screen container with bg illustration.
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/layouts/Auth/AuthLayout.jsx`
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/layouts/Auth/styles.js`

6. **Card primitives** — white card + colored icon chip, exactly what you'd reuse for dataset / job stats tiles.
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/features/dashboard/executive/Executive.styles.jsx` (`CardWrapper`, `CardIconWrapper`).

7. **HelmetProvider + HTMLHead title helper.**
   - `/Users/tishant/Desktop/hilabs_codebase/mcheck-provider-web-ui-v2/src/components/HTMLHead` and the `<HTMLHead title="..." />` usage seen at the top of `BaseLayout` and `ExecutivePage`.

**Caveats / things to drop on the way:**
- `BaseLayout` is fat (~295 lines) with PDA-specific Redux selectors (filters, forecast, NA popups, session expiry). Lift only the JSX shell + nav-open state; cut all `useSelector`/`fetch*Thunks`/forecast/NA logic.
- Drawer widths (`68.8px` / `189.8px`) are magic constants — promote them to theme tokens for the POC.
- The whole UI is bound to the `@hilabs-react-ui-components/*` package family (their themed MUI v5 wrappers: `HilabsBox`, `HilabsStack`, `HilabsDrawer`, `HilabsTabs`, `HilabsTypography`, `HilabsIconify` for Iconify icons, `HilabsThemeProvider`). If the Datalake POC won't pull in those packages, every `Hilabs*` import maps 1:1 to MUI v5's `Box`/`Stack`/`Drawer`/`Tabs`/`Typography` + the standalone `@iconify/react` `Icon` component — straightforward swap.
- MUI X DataGrid Pro license is set in `App.jsx`; if you reuse `<DataGridPro>`-style tables you'll need the license.
- No global TopBar exists — if the POC needs breadcrumbs / global search, you'll have to build that piece from scratch (none of the components/* folders contain an AppBar/TopBar).