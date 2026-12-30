import { useEffect, useRef, useState } from 'react'
import { api, type Meta, type Snapshot } from './api'

export type Kind = 'lag' | 'traffic' | 'flow' | 'read' | 'published' | 'parts' | 'number'
/** Widgets about a topic. The others are about a consumer group. */
export const ON_TOPIC: Kind[] = ['traffic', 'published']
export type Widget = { id: string; kind: Kind; target: string; wide?: boolean }
export type Board = { id: string; name: string; cluster: string; widgets: Widget[] }

/** Dashboards saved by the earlier free-form canvas had positions and other kind names. */
function upgrade(boards: any[]): Board[] {
  const kinds: Record<string, Kind> = { rate: 'traffic', tape: 'parts' }
  return boards.map((b) => ({
    ...b,
    widgets: [...b.widgets]
      .sort((p: any, q: any) => (p.y ?? 0) - (q.y ?? 0) || (p.x ?? 0) - (q.x ?? 0))
      .map((w: any) => ({ id: w.id, kind: kinds[w.kind] ?? w.kind, target: w.target, wide: w.wide ?? w.w > 30 })),
  }))
}

function starter(cluster: string, snap?: Snapshot): Board {
  const [g, next] = snap ? [...snap.groups].sort((a, b) => b.lag - a.lag) : []
  const t = snap?.topics.find((x) => !x.internal)
  const widgets: Widget[] = []
  if (t) widgets.push({ id: 'a', kind: 'traffic', target: t.name })
  if (g) {
    widgets.push({ id: 'b', kind: 'number', target: g.name })
    widgets.push({ id: 'c', kind: 'parts', target: g.name })
    widgets.push({ id: 'd', kind: 'lag', target: g.name })
  }
  if (next) widgets.push({ id: 'e', kind: 'lag', target: next.name, wide: true })
  return { id: `${cluster}-first`, name: 'Operations', cluster, widgets }
}

/** Dashboards live here so the sidebar and the page share them. */
export function useBoards(meta?: Meta, cluster?: string, snap?: Snapshot) {
  const [all, setAll] = useState<Board[]>()
  const [note, setNote] = useState('')
  const dirty = useRef(false)

  useEffect(() => {
    api<Board[] | null>('/dashboards')
      .then((b) => setAll(upgrade(b ?? JSON.parse(localStorage.getItem('kmat.boards') ?? '[]'))))
      .catch((e) => setNote(e.message))
  }, [])

  // Save shortly after the last change. Realtime mode has no database, so use the browser.
  useEffect(() => {
    if (!all || !dirty.current || !meta) return
    const t = setTimeout(() => {
      if (meta.mode === 'flexi')
        api('/dashboards', { method: 'PUT', body: all }).then(() => setNote(''), (e) => setNote(`Not saved: ${e.message}`))
      else localStorage.setItem('kmat.boards', JSON.stringify(all))
    }, 600)
    return () => clearTimeout(t)
  }, [all, meta?.mode])

  const mine = all?.filter((b) => b.cluster === cluster) ?? []
  const boards = mine.length || !cluster ? mine : [starter(cluster, snap)]

  const change = (next: Board[]) => {
    dirty.current = true
    setAll(next)
  }
  const save = (b: Board) => {
    const list = all ?? []
    change(list.some((x) => x.id === b.id) ? list.map((x) => (x.id === b.id ? b : x)) : [...list, b])
  }
  const create = () => {
    const b: Board = { id: `${cluster}-${Date.now().toString(36)}`, name: `Dashboard ${boards.length + 1}`, cluster: cluster!, widgets: [] }
    // Keep the starter dashboard if it has not been saved yet.
    change([...(all ?? []), ...(mine.length ? [] : boards), b])
    return b.id
  }
  const remove = (id: string) => change((all ?? []).filter((x) => x.id !== id))

  return { boards, ready: !!all, note, save, create, remove }
}

export type Boards = ReturnType<typeof useBoards>
