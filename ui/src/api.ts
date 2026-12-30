import { useEffect, useState } from 'react'

export type Partition = { id: number; leader: number; replicas: number[]; isr: number[]; start: number; end: number }
export type Topic = {
  stale?: boolean
  name: string
  internal: boolean
  partitions: Partition[]
  rateIn: number
  // Null when the cluster does not report it.
  bytesIn: number | null
  bytesOut: number | null
  logSize: number | null
  produceRate: number | null
  fetchRate: number | null
}
export type GroupPartition = { id: number; committed: number; end: number; lag: number }
export type Group = {
  stale?: boolean
  name: string
  state: string
  members: number
  lag: number
  rateOut: number
  topics: { topic: string; partitions: GroupPartition[] }[]
  consumers: { id: string; host: string; partitions: { topic: string; partitions: number[] }[] }[]
  rebalances: number | null
  rebalanceMs: number | null
  lastCommit: number | null
  commitRate: number | null
}
export type Snapshot = {
  /** Set by the UI when the cluster cannot be reached, so these figures are old. */
  stale?: boolean
  ts: number
  version: string | null
  controller: number | null
  brokers: { id: number; host: string; port: number }[]
  topics: Topic[]
  groups: Group[]
}
export type Cluster = {
  id: string
  name: string
  environment: string
  kind: string
  bootstrap: string
  schemaRegistry: boolean
  allowPublish: boolean
  error: string | null
}
export type Meta = { mode: 'flexi' | 'realtime'; retentionHours: number; refreshSecs: number; version: string; clusters: Cluster[] }
export type Point = [number, number]

export type Schedule = { days: boolean[]; from: string; to: string; tz: string }
export type Rule = {
  id: string
  cluster: string
  name: string
  enabled: boolean
  severity: 'info' | 'warning' | 'critical'
  metric: string
  target: string
  op: '>' | '<'
  threshold: number
  forSecs: number
  repeatMinutes: number
  notifyResolved: boolean
  emailTo: string[]
  webex: boolean
  webexRoomId: string
  subject: string
  body: string
  schedule: Schedule | null
}
export type Delivery = { channel: string; error: string | null }
export type RuleState = { firing: boolean; active: boolean; value: number | null; since: number | null; delivery: Delivery[] }
export type AlertEvent = { ts: number; rule: string; name: string; cluster: string; state: string; value: number; to: string }
export type AlertData = { rules: { rule: Rule; state: RuleState }[]; events: AlertEvent[] }

/** Work the server does in the background: publishing many messages, or packing many into a zip file. */
export type Job = {
  id: string
  kind: 'publish' | 'export'
  name: string
  status: 'running' | 'done' | 'failed'
  error: string | null
  total: number
  done: number
  failed: number
  reasons: string[]
  partitions: { id: number; first: number; last: number; count: number }[]
  ms: number
  perSecond: number
  /** A zip file is waiting to be downloaded. */
  ready: boolean
  downloaded: boolean
  details: { files?: { file: string; messages: number }[]; bytes?: number; stopped?: 'limit' | 'size' | 'time' | null; advancing?: string; advanced?: string; advanceError?: string }
}

/** Fired when the server no longer accepts the session. */
export const SIGNED_OUT = 'kmat:signed-out'

/** `raw` sends text or a file as it is. */
export async function api<T>(path: string, init?: { method?: string; body?: unknown; raw?: string | Blob }): Promise<T> {
  const res = await fetch('/api' + path, {
    method: init?.method,
    headers: init?.body ? { 'content-type': 'application/json' } : init?.raw ? { 'content-type': 'text/plain' } : undefined,
    body: init?.body ? JSON.stringify(init.body) : init?.raw,
  })
  if (!res.ok) {
    if (res.status === 401 && path !== '/login') dispatchEvent(new Event(SIGNED_OUT))
    const body = await res.json().catch(() => null)
    throw new Error(body?.error ?? `Request failed (${res.status})`)
  }
  return (res.status === 204 ? undefined : await res.json()) as T
}

let paused = false
/** Stops the screen refreshing. The server keeps collecting. */
export const setPaused = (p: boolean) => {
  paused = p
}

/** Loads a path now and again every `every` seconds. Keeps the last good data on failure. */
export function usePoll<T>(path: string | null, every = 10) {
  const [state, setState] = useState<{ path: string | null; data?: T; error?: string }>({ path })
  const [bump, setBump] = useState(0)
  useEffect(() => {
    if (!path) return
    let live = true
    let timer = 0
    const run = async (first: boolean) => {
      if (first || !paused) {
        try {
          const data = await api<T>(path)
          if (live) setState({ path, data })
        } catch (e) {
          if (live) setState((s) => ({ path, data: s.path === path ? s.data : undefined, error: (e as Error).message }))
        }
      }
      if (live && every) timer = window.setTimeout(run, every * 1000, false)
    }
    run(true)
    return () => {
      live = false
      clearTimeout(timer)
    }
  }, [path, every, bump])
  const current = state.path === path
  return { data: current ? state.data : undefined, error: current ? state.error : undefined, reload: () => setBump((n) => n + 1) }
}

/** Follows a job until nothing about it changes any more. */
export function useJob() {
  const [job, setJob] = useState<Job>()
  const [error, setError] = useState('')
  const waiting = job?.status === 'running' || job?.ready || (!!job?.details.advancing && !job.downloaded)
  useEffect(() => {
    if (!job || !waiting) return
    const t = setTimeout(() => {
      api<Job>(`/jobs/${job.id}`).then(setJob, (e) => {
        setError(e.message)
        setJob(undefined)
      })
    }, 400)
    return () => clearTimeout(t)
  }, [job, waiting])
  return {
    job,
    error,
    follow: (j?: Job) => {
      setError('')
      setJob(j)
    },
  }
}

export const series = (cluster: string, metric: string, secs: number) =>
  `/clusters/${encodeURIComponent(cluster)}/series?metric=${encodeURIComponent(metric)}&secs=${secs}`

export const href = (...parts: string[]) => '#/' + parts.map(encodeURIComponent).join('/')
export const go = (...parts: string[]) => {
  location.hash = href(...parts)
}
