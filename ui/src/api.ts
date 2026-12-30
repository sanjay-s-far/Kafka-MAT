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
  /** Running total of messages read. */
  readTotal: number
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
  details: { files?: { file: string; messages: number }[]; bytes?: number; stopped?: 'limit' | 'size' | 'time' | null; advanced?: string; advanceError?: string | null }
}

/** Fired when the server no longer accepts the session. */
export const SIGNED_OUT = 'kmat:signed-out'

export class ApiError extends Error {
  constructor(message: string, readonly status: number) {
    super(message)
  }
}

/** `raw` sends text or a file as it is. Its type keeps pages of other sites from doing the same. */
export async function api<T>(path: string, init?: { method?: string; body?: unknown; raw?: string | Blob }): Promise<T> {
  const res = await fetch('/api' + path, {
    method: init?.method,
    headers: init?.body ? { 'content-type': 'application/json' } : init?.raw ? { 'content-type': 'application/octet-stream' } : undefined,
    body: init?.body ? JSON.stringify(init.body) : init?.raw,
  })
  if (!res.ok) {
    if (res.status === 401 && path !== '/login') dispatchEvent(new Event(SIGNED_OUT))
    const body = await res.json().catch(() => null)
    throw new ApiError(body?.error ?? `Request failed (${res.status})`, res.status)
  }
  return (res.status === 204 ? undefined : await res.json()) as T
}

/** The zip file of a job, once all of it has arrived. */
export async function zipOf(job: Job): Promise<Blob> {
  const res = await fetch(`/api/jobs/${job.id}/file`)
  if (!res.ok) throw new ApiError((await res.json().catch(() => null))?.error ?? `Download failed (${res.status})`, res.status)
  const file = await res.blob()
  if (file.size !== job.details.bytes) throw new Error('The download was not complete. Try again.')
  return file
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

const remembered = (key: string) => {
  try {
    return sessionStorage.getItem(key) ?? undefined
  } catch {
    return undefined
  }
}

/** Follows a job until nothing about it changes any more. The browser tab remembers it under `key`, so it is found again after leaving the page. */
export function useJob(key: string) {
  const [id, setId] = useState(() => remembered(key))
  const [job, setJob] = useState<Job>()
  const [error, setError] = useState('')
  const [failures, setFailures] = useState(0)
  const running = job?.status === 'running'
  const settled = !id || (job && !running && !job.ready)

  const follow = (j?: Job) => {
    setError('')
    setFailures(0)
    setJob(j)
    setId(j?.id)
    try {
      if (j) sessionStorage.setItem(key, j.id)
      else sessionStorage.removeItem(key)
    } catch {
      // Storage is blocked: the job is followed until the page is left.
    }
  }
  useEffect(() => {
    if (settled) return
    let live = true
    const wait = failures ? 2000 : !job ? 0 : running ? 400 : 10_000
    const t = setTimeout(() => {
      api<Job>(`/jobs/${id}`).then(
        (j) => {
          if (!live) return
          setError('')
          setFailures(0)
          setJob(j)
        },
        (e) => {
          if (!live) return
          if ((e as ApiError).status === 404) follow()
          // The server goes on with the work, so a lost connection is no reason to forget it.
          else setFailures((n) => n + 1)
          setError((e as ApiError).status === 404 ? e.message : `The progress is not known right now (${e.message}). Trying again.`)
        },
      )
    }, wait)
    return () => {
      live = false
      clearTimeout(t)
    }
  }, [id, job, settled, failures])
  return { job, error, follow, /** Also until a remembered job was found again. */ running: running || (!!id && !job) }
}

export const series = (cluster: string, metric: string, secs: number) =>
  `/clusters/${encodeURIComponent(cluster)}/series?metric=${encodeURIComponent(metric)}&secs=${secs}`

export const href = (...parts: string[]) => '#/' + parts.map(encodeURIComponent).join('/')
export const go = (...parts: string[]) => {
  location.hash = href(...parts)
}
