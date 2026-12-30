import type { Group, Point, Schedule, Snapshot, Topic } from './api'

/** Lag past this many messages is marked as behind. Alerts use their own thresholds. */
export const BEHIND = 1000

export const sum = (a: number[]) => a.reduce((x, y) => x + y, 0)
export const n0 = (v: number) => Math.round(v).toLocaleString('en-US')
export const k1 = (v: number) => (v >= 1e6 ? +(v / 1e6).toFixed(1) + 'M' : v >= 10000 ? (v / 1000).toFixed(1) + 'K' : n0(v))
export const plural = (n: number, word: string) => `${n0(n)} ${word}${n === 1 ? '' : 's'}`

/** Value and unit, apart, so the unit can be drawn smaller. A dash when not reported. */
export function size(n: number | null, per = ''): [string, string] {
  if (n === null) return ['—', '']
  const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
  const i = n < 1 ? 0 : Math.min(units.length - 1, Math.floor(Math.log(n) / Math.log(1000)))
  const v = n / 1000 ** i
  return [v.toFixed(i && v < 100 ? 1 : 0), units[i] + per]
}

export const lagStatus = (g: Group) => (g.stale ? 'unknown' : !g.members ? 'none' : g.lag > BEHIND ? 'behind' : 'ok')
export const WORD = { none: 'No members', behind: 'Behind', ok: 'Keeping up', unknown: 'Unknown' }
export const COLOR = { none: 'var(--mute)', behind: 'var(--del)', ok: 'var(--ok)', unknown: 'var(--del)' }

export const missing = (t: Topic) => t.partitions.filter((p) => p.isr.length < p.replicas.length).length
export const kept = (t: Topic) => sum(t.partitions.map((p) => (p.start < 0 || p.end < 0 ? 0 : p.end - p.start)))
export const health = (t: Topic) =>
  t.stale ? { status: 'Unknown', color: 'var(--del)' } : missing(t) ? { status: 'Missing a replica', color: 'var(--del)' } : { status: 'In sync', color: 'var(--ok)' }

/** The last snapshot, with every status in it marked as unknown. */
export const markStale = (s: Snapshot): Snapshot => ({
  ...s,
  stale: true,
  topics: s.topics.map((t) => ({ ...t, stale: true })),
  groups: s.groups.map((g) => ({ ...g, stale: true })),
})

export const readers = (snap: Snapshot, topic: string) => snap.groups.filter((g) => g.topics.some((t) => t.topic === topic))
/** The topic a group is furthest behind on. */
export const mainTopic = (g: Group) =>
  [...g.topics].sort((a, b) => sum(b.partitions.map((p) => p.lag)) - sum(a.partitions.map((p) => p.lag)))[0]

/** Running totals, as the server stores them under topic.count and group.count. */
export const written = (snap: Snapshot, topic: string): Point => [snap.ts, sum(snap.topics.find((t) => t.name === topic)?.partitions.map((p) => p.end) ?? [])]
export const consumed = (snap: Snapshot, g: Group): Point => [snap.ts, sum(g.topics.flatMap((t) => t.partitions.map((p) => p.committed)))]

export function brokerHealth(snap: Snapshot, id: number) {
  const parts = snap.topics.flatMap((t) => t.partitions)
  const held = parts.filter((p) => p.replicas.includes(id))
  const behind = held.filter((p) => !p.isr.includes(id)).length
  return { held: held.length, led: parts.filter((p) => p.leader === id).length, behind }
}

export const METRICS: Record<string, { label: string; on: 'group' | 'topic' | 'cluster' }> = {
  group_lag: { label: 'Consumer lag', on: 'group' },
  group_members: { label: 'Active consumers', on: 'group' },
  topic_rate_in: { label: 'Messages in', on: 'topic' },
  under_replicated: { label: 'Replicas missing', on: 'topic' },
  partition_lag: { label: 'Largest partition lag', on: 'group' },
  group_rate_out: { label: 'Read rate', on: 'group' },
  topic_bytes_in: { label: 'Bytes in', on: 'topic' },
  offline_partitions: { label: 'Offline partitions', on: 'cluster' },
}

/** The current value a rule watches, worked out the same way the server does. */
export function metricValue(snap: Snapshot, metric: string, target: string): number | null {
  const g = snap.groups.find((x) => x.name === target)
  const t = snap.topics.find((x) => x.name === target)
  switch (metric) {
    case 'group_lag': return g ? g.lag : null
    case 'partition_lag': return g ? Math.max(0, ...g.topics.flatMap((x) => x.partitions.map((p) => p.lag))) : null
    case 'group_rate_out': return g ? g.rateOut : null
    case 'group_members': return g ? g.members : null
    case 'topic_rate_in': return t ? t.rateIn : null
    case 'topic_bytes_in': return t ? t.bytesIn : null
    case 'under_replicated': return target ? (t ? missing(t) : null) : sum(snap.topics.map(missing))
    case 'offline_partitions': return sum(snap.topics.map((x) => x.partitions.filter((p) => p.leader < 0).length))
    default: return null
  }
}

export const DAYS = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']

export function scheduleText(s: Schedule | null) {
  if (!s) return 'All the time'
  const on = DAYS.filter((_, i) => s.days[i]).map((d) => d.slice(0, 3))
  const days = on.length === 7 ? 'Every day' : s.days.join() === 'true,true,true,true,true,false,false' ? 'Mon to Fri' : on.join(', ') || 'No days picked'
  return `${days}, ${s.from} to ${s.to}`
}
