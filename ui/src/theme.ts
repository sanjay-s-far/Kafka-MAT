import { useLayoutEffect, useState } from 'react'

const SYSTEM = matchMedia('(prefers-color-scheme: dark)')
const KEY = 'kmat.theme'

const read = () => {
  try {
    // Earlier versions saved "light" here without anyone choosing it.
    localStorage.removeItem('kmat.colors')
    return localStorage.getItem(KEY)
  } catch {
    return null
  }
}

/** Follows the system, also when it changes while the page is open. The switch overrides it, until it is switched back to what the system uses. */
export function useTheme() {
  const [system, setSystem] = useState(SYSTEM.matches)
  const [chosen, setChosen] = useState(read)
  const dark = chosen ? chosen === 'dark' : system

  useLayoutEffect(() => {
    const onChange = () => setSystem(SYSTEM.matches)
    SYSTEM.addEventListener('change', onChange)
    return () => SYSTEM.removeEventListener('change', onChange)
  }, [])
  useLayoutEffect(() => {
    document.documentElement.classList.toggle('dark', dark)
  }, [dark])

  const toggle = () => {
    const next = !dark === system ? null : dark ? 'light' : 'dark'
    setChosen(next)
    try {
      if (next) localStorage.setItem(KEY, next)
      else localStorage.removeItem(KEY)
    } catch {
      // Storage is blocked: the choice lasts until the page is closed.
    }
  }
  return { dark, toggle }
}
