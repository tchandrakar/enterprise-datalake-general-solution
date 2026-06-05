import { useEffect } from 'react'

/**
 * Sets document.title to "<title> · <app>". Replaces react-helmet-async (which
 * was a private-registry-adjacent extra dependency) with a one-line effect.
 */
export default function usePageTitle(title) {
  useEffect(() => {
    const app = import.meta.env.VITE_APP_NAME || 'HiLabs Datalake POC'
    document.title = title ? `${title} · ${app}` : app
  }, [title])
}
