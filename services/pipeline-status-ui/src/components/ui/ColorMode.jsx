// DESIGN LAYER — color-mode (light/dark) provider + hook.
//
// Owns the live MUI theme: holds the current mode, builds the theme via
// makeTheme(mode), and renders ThemeProvider + CssBaseline. The choice is
// persisted to localStorage so a refresh keeps it. Pages never touch this —
// only App.jsx (mounts the provider) and the top-bar toggle (reads useColorMode)
// consume it, keeping the design system confined to theme/ + components/ui/.

import { createContext, useCallback, useContext, useMemo, useState } from 'react'
import PropTypes from 'prop-types'

import { ThemeProvider } from '@mui/material/styles'
import CssBaseline from '@mui/material/CssBaseline'

import { COLOR_MODES, makeTheme } from '../../theme'

const STORAGE_KEY = 'ps-ui.color-mode'
const DEFAULT_MODE = 'dark'

const ColorModeContext = createContext({
  mode: DEFAULT_MODE,
  toggle: () => {},
  setMode: () => {},
})

/** Read mode + toggle from anywhere under <ColorModeProvider>. */
export const useColorMode = () => useContext(ColorModeContext)

function readInitialMode(fallback) {
  try {
    const stored = window.localStorage.getItem(STORAGE_KEY)
    if (COLOR_MODES.includes(stored)) return stored
  } catch {
    /* localStorage unavailable (SSR / privacy mode) — fall through */
  }
  return fallback
}

export function ColorModeProvider({ children, defaultMode = DEFAULT_MODE }) {
  const [mode, setModeState] = useState(() => readInitialMode(defaultMode))

  const setMode = useCallback((next) => {
    const m = COLOR_MODES.includes(next) ? next : DEFAULT_MODE
    setModeState(m)
    try {
      window.localStorage.setItem(STORAGE_KEY, m)
    } catch {
      /* ignore persistence failures */
    }
  }, [])

  const toggle = useCallback(() => {
    setMode(mode === 'dark' ? 'light' : 'dark')
  }, [mode, setMode])

  const theme = useMemo(() => makeTheme(mode), [mode])
  const value = useMemo(() => ({ mode, toggle, setMode }), [mode, toggle, setMode])

  return (
    <ColorModeContext.Provider value={value}>
      <ThemeProvider theme={theme}>
        <CssBaseline />
        {children}
      </ThemeProvider>
    </ColorModeContext.Provider>
  )
}

ColorModeProvider.propTypes = {
  children: PropTypes.node,
  defaultMode: PropTypes.oneOf(COLOR_MODES),
}
