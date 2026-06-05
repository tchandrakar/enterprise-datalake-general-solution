import { Provider as ReduxProvider } from 'react-redux'
import { RouterProvider } from 'react-router-dom'

// Roboto (public npm) — the MUI default font family. Replaces the private
// Satoshi webfont. Swapping to HiLabs typography happens in src/theme.
import '@fontsource/roboto/300.css'
import '@fontsource/roboto/400.css'
import '@fontsource/roboto/500.css'
import '@fontsource/roboto/700.css'

import { ColorModeProvider } from './components/ui'
import SnackbarProvider from './components/Snackbar/SnackbarProvider'
import { store } from './redux/store'
import { router } from './routes'

/**
 * App shell provider tree:
 *   Redux (RTK Query + slices)
 *     └ ColorModeProvider  (light/dark mode + MUI ThemeProvider + CssBaseline)
 *         └ Snackbar (notistack)          (toast feed)
 *             └ RouterProvider            (URL-based routing, refresh-persistent)
 *
 * The design system is confined to ColorModeProvider/theme + components/ui.
 * Everything below RouterProvider (pages) is design-library-agnostic. The active
 * color mode is owned + persisted (localStorage) by ColorModeProvider; the
 * top-bar toggle flips it via useColorMode().
 */
export default function App() {
  return (
    <ReduxProvider store={store}>
      <ColorModeProvider defaultMode="dark">
        <SnackbarProvider>
          <RouterProvider router={router} />
        </SnackbarProvider>
      </ColorModeProvider>
    </ReduxProvider>
  )
}
