import { useState, type ReactNode } from 'react'
import { series, usePoll, type GroupPartition, type Point } from './api'
import { DAYS, k1, n0, sum } from './data'

export function Head({ title, status, color, sub, children }: { title: ReactNode; status?: string; color?: string; sub: ReactNode; children?: ReactNode }) {
  return (
    <div className="head">
      <div className="title">
        <div className="name-line">
          <h1>{title}</h1>
          {status && <b style={{ color }}>{status}</b>}
        </div>
        <p className="sub">{sub}</p>
      </div>
      {children}
    </div>
  )
}

export function Segments<T extends string | number>({ label, options, value, onChange }: {
  label: string
  options: [T, string][]
  value: T
  onChange: (v: T) => void
}) {
  return (
    <div className="segs" role="group" aria-label={label}>
      {options.map(([v, name]) => (
        <button type="button" key={v} className="seg" aria-pressed={v === value} onClick={() => onChange(v)}>
          {name}
        </button>
      ))}
    </div>
  )
}

const RANGES: [number, string][] = [[900, '15 min'], [3600, '1 hour'], [21600, '6 hours'], [86400, '24 hours'], [604800, '7 days'], [2592000, '30 days']]

export const Ranges = ({ hours, value, onChange }: { hours: number; value: number; onChange: (s: number) => void }) => (
  <Segments label="Time range" options={RANGES.filter(([s]) => s <= hours * 3600)} value={value} onChange={onChange} />
)

export function Switch({ label, checked, onChange, disabled }: { label: string; checked: boolean; onChange: () => void; disabled?: boolean }) {
  return (
    <button type="button" role="switch" className="switch" aria-checked={checked} aria-label={label} onClick={onChange} disabled={disabled}>
      <i />
    </button>
  )
}

export type Kpi = { name: string; value: ReactNode; unit?: string; color?: string }

export const Kpis = ({ items }: { items: Kpi[] }) => (
  <section aria-label="Key numbers" className="card kpis">
    {items.map((k) => (
      <div key={k.name}>
        <div className="mute small">{k.name}</div>
        <div className="big num" style={{ color: k.color }}>
          {k.value}
          <small> {k.unit}</small>
        </div>
      </div>
    ))}
  </section>
)

export const Plus = () => (
  <svg width="12" height="12" viewBox="0 0 14 14" aria-hidden="true" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round">
    <path d="M7 1v12M1 7h12" />
  </svg>
)

export const Back = ({ to, children }: { to: string; children: ReactNode }) => (
  <a className="back" href={to}>
    <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round">
      <path d="M9 2L4 7l5 5" />
    </svg>
    {children}
  </a>
)

/** A round number at or above `v`, for the top of an axis. */
const nice = (v: number) => {
  const p = 10 ** Math.floor(Math.log10(Math.max(v, 1)))
  return p * [1, 1.5, 2, 3, 4, 5, 6, 8, 10].find((m) => m * p >= v)!
}
const axis = (v: number) => (v >= 1e6 ? +(v / 1e6).toFixed(1) + 'M' : v >= 1000 ? +(v / 1000).toFixed(1) + 'K' : String(+v.toFixed(1)))

const clock = (ts: number, secs: number) => {
  const d = new Date(ts * 1000)
  const hm = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
  return secs > 86400 ? `${DAYS[(d.getDay() + 6) % 7].slice(0, 3)} ${hm}` : hm
}

export type Line = { name: string; metric: string; color: string }

/** The first line is solid with a tint; a second one is dotted, with the gap between them tinted. */
export function Chart({ cluster, lines, secs, height = 150, raise }: {
  cluster: string
  lines: Line[]
  secs: number
  height?: number
  /** Lift the bottom of the axis when the values sit far above zero. */
  raise?: boolean
}) {
  const a = usePoll<Point[]>(series(cluster, lines[0].metric, secs))
  const b = usePoll<Point[]>(lines[1] ? series(cluster, lines[1].metric, secs) : null)
  const data = [a.data ?? [], b.data ?? []].slice(0, lines.length)
  const [hover, setHover] = useState<number | null>(null)
  const times = data[0].map((p) => p[0])

  if (times.length < 2)
    return (
      <div className="waiting" style={{ height: height + 48 }}>
        {a.error ?? 'History appears after two or three refreshes.'}
      </div>
    )

  const all = data.flat().map((p) => p[1])
  const hi = nice(Math.max(1, ...all) * 1.15)
  const min = Math.min(...all)
  const step = 10 ** Math.floor(Math.log10(hi)) / 2
  const lo = raise && min > hi * 0.4 ? Math.floor((min * 0.8) / step) * step : 0
  const t0 = times[0]
  const t1 = times[times.length - 1]
  const x = (t: number) => ((t - t0) / (t1 - t0 || 1)) * 100
  const y = (v: number) => 100 - ((v - lo) / (hi - lo)) * 100
  const points = data.map((pts) => pts.map((p) => `${x(p[0]).toFixed(2)} ${y(p[1]).toFixed(2)}`))
  const paths = points.map((p) => (p.length ? 'M' + p.join('L') : ''))
  const area = points[1]?.length ? `${paths[0]}L${[...points[1]].reverse().join('L')}Z` : `${paths[0]}L100 100L0 100Z`
  const at = hover !== null && hover < times.length ? hover : times.length - 1

  return (
    <>
      <div className="chart-keys num">
        {lines.map((l, i) => (
          <span key={l.metric}>
            <i style={{ background: i ? 'var(--ink)' : l.color }} />
            {l.name} <b>{k1(data[i].find((p) => p[0] === times[at])?.[1] ?? 0)}</b>
          </span>
        ))}
        <span>{hover === null ? 'Now' : clock(times[at], secs)}</span>
      </div>
      <div className="chart-box">
        <div
          className="plot"
          style={{ height }}
          onPointerLeave={() => setHover(null)}
          onPointerMove={(e) => {
            const r = e.currentTarget.getBoundingClientRect()
            const t = t0 + ((e.clientX - r.left) / r.width) * (t1 - t0)
            setHover(times.reduce((best, v, i) => (Math.abs(v - t) < Math.abs(times[best] - t) ? i : best), 0))
          }}
        >
          <svg viewBox="0 0 100 100" preserveAspectRatio="none" role="img" aria-label={lines.map((l) => l.name).join(' and ')}>
            <path d={area} fill={lines[0].color} opacity="0.1" />
            <path d={paths[0]} fill="none" stroke={lines[0].color} strokeWidth="2" strokeLinejoin="round" />
            {paths[1] && <path d={paths[1]} fill="none" stroke="var(--ink)" strokeWidth="2" strokeDasharray="2 4" strokeLinecap="round" strokeLinejoin="round" />}
          </svg>
          {hover !== null && <div className="cursor" style={{ left: `${x(times[at])}%` }} />}
        </div>
        <div className="y-axis num">
          <span>{axis(hi)}</span>
          <span>{axis((lo + hi) / 2)}</span>
          <span>{axis(lo)}</span>
        </div>
      </div>
      <div className="x-axis num">
        <span>{clock(t0, secs)}</span>
        <span>{clock((t0 + t1) / 2, secs)}</span>
        <span>Now</span>
      </div>
    </>
  )
}

/** How many messages, in even stretches of time. Worked out from a running total, so it is exact and survives restarts. */
export function CountChart({ cluster, metric, secs, now, height = 150 }: {
  cluster: string
  metric: string
  secs: number
  /** The total right now, which is newer than the stored history. */
  now: Point
  height?: number
}) {
  const { data, error } = usePoll<Point[]>(series(cluster, metric, secs))
  const [hover, setHover] = useState<number | null>(null)
  const points = [...(data ?? []).filter((p) => p[0] < now[0]), now]
  if (points.length < 2)
    return (
      <div className="waiting" style={{ height: height + 48 }}>
        {error ?? 'Counts appear after a minute.'}
      </div>
    )

  // Totals are stored once a minute, so shorter stretches would show nothing new.
  const slots = Math.min(48, Math.floor(secs / 60))
  const width = secs / slots
  const begin = now[0] - secs
  const counts: number[] = Array(slots).fill(0)
  let all = 0
  points.slice(1).forEach(([end, total], i) => {
    const [start, before] = points[i]
    const more = Math.max(0, total - before)
    all += more
    // Shared by the bars it spans, since measurements and bars do not begin at the same time.
    for (let s = Math.max(0, Math.floor((start - begin) / width)); s < slots && begin + s * width < end; s++) {
      const inside = Math.min(end, begin + (s + 1) * width) - Math.max(start, begin + s * width)
      counts[s] += (more * Math.max(0, inside)) / (end - start)
    }
  })
  const hi = nice(Math.max(1, ...counts) * 1.1)
  const at = hover !== null && hover < slots ? hover : null
  const span = width < 5400 ? `${Math.round(width / 60)} min` : `${+(width / 3600).toFixed(1)} h`

  return (
    <>
      <div className="chart-keys num">
        <span><i style={{ background: 'var(--acc)' }} />In this period <b>{n0(all)}</b></span>
        <span>{at === null ? `Each bar is ${span}` : <>{clock(begin + at * width, secs)} to {clock(begin + (at + 1) * width, secs)} <b>{n0(counts[at])}</b></>}</span>
      </div>
      <div className="chart-box">
        <div className="plot counts" style={{ height }} role="img" aria-label={`${n0(all)} messages in this period`} onPointerLeave={() => setHover(null)}>
          {counts.map((c, i) => (
            <div key={i} onPointerEnter={() => setHover(i)}>
              <i style={{ height: c ? `max(2px, ${(c / hi) * 100}%)` : 0, opacity: at === null || at === i ? 1 : 0.5 }} />
            </div>
          ))}
        </div>
        <div className="y-axis num">
          <span>{axis(hi)}</span>
          <span>{axis(hi / 2)}</span>
          <span>0</span>
        </div>
      </div>
      <div className="x-axis num">
        <span>{clock(begin, secs)}</span>
        <span>{clock(begin + secs / 2, secs)}</span>
        <span>Now</span>
      </div>
    </>
  )
}

export function CountCard({ title, ...chart }: { title: string } & Parameters<typeof CountChart>[0]) {
  return (
    <section aria-label={title} className="card" style={{ flex: '1 1 400px', padding: '18px 20px 14px' }}>
      <h2>{title}</h2>
      <CountChart {...chart} />
    </section>
  )
}

export const Bar = ({ label, part, color = 'var(--acc)' }: { label: string; part: number; color?: string }) => (
  <div className="bar" role="progressbar" aria-label={label} aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.floor(part * 100)}>
    <i style={{ width: `${Math.min(1, part) * 100}%`, background: color }} />
  </div>
)

export function ChartCard({ title, ...chart }: { title: string } & Parameters<typeof Chart>[0]) {
  return (
    <section aria-label={title} className="card" style={{ flex: '1 1 400px', padding: '18px 20px 14px' }}>
      <h2>{title}</h2>
      <Chart {...chart} />
    </section>
  )
}

/** One column per partition, tallest first in the eye. */
export function PartitionBars({ partitions, behind, height }: { partitions: GroupPartition[]; behind: boolean; height: number }) {
  if (!partitions.length) return <p className="mute">No committed offsets yet.</p>
  const n = partitions.length
  const top = partitions.reduce((a, b) => (b.lag > a.lag ? b : a))
  const total = sum(partitions.map((p) => p.lag))
  const uneven = n > 1 && top.lag > (total / n) * 2
  const gap = n > 48 ? 1 : n > 12 ? 2 : 6
  const every = Math.ceil(n / 8)
  return (
    <>
      <div role="img" aria-label={`Messages waiting on each of ${n} partitions. Partition ${top.id} is highest with ${n0(top.lag)}`}>
        <div className="bars" style={{ gap, height }}>
          {partitions.map((p) => (
            <div key={p.id} className="hit" title={`Partition ${p.id}: ${n0(p.lag)} waiting. Read up to ${n0(p.committed)}, newest is ${n0(p.end)}`}>
              <span className="num" style={{ fontWeight: p === top ? 700 : 400 }}>{n <= 8 || p === top ? k1(p.lag) : ''}</span>
              <i
                style={{
                  height: `calc((100% - 22px) * ${top.lag ? Math.max(0.015, p.lag / top.lag) : 0.015})`,
                  background: p === top && uneven && behind ? 'var(--del)' : 'var(--bar)',
                }}
              />
            </div>
          ))}
        </div>
        <div className="ticks num" style={{ gap }}>
          {partitions.map((p, i) => (
            <span key={p.id}>{n <= 12 || i % every === 0 ? p.id : ''}</span>
          ))}
        </div>
      </div>
      <p className="mute small">
        {!total ? 'Nothing is waiting.' : uneven ? `Partition ${top.id} holds ${Math.round((top.lag / total) * 100)}% of the backlog.` : `Spread fairly evenly across ${n} partitions.`}
      </p>
    </>
  )
}

export const Mark = () => (
  <svg width="34" height="34" viewBox="205 202 608 608" aria-hidden="true">
    <path d="M262 264a38 38 0 0 1 38-38h40a38 38 0 0 1 38 38v88a38 38 0 0 1-38 38h-40a38 38 0 0 1-38-38zM262 468a38 38 0 0 1 38-38h40a38 38 0 0 1 38 38v88a38 38 0 0 1-38 38h-40a38 38 0 0 1-38-38zM262 672a38 38 0 0 1 38-38h40a38 38 0 0 1 38 38v88a38 38 0 0 1-38 38h-40a38 38 0 0 1-38-38z" fill="var(--ink)" />
    <path d="M577 400L472 512L688 742" fill="none" stroke="var(--acc)" strokeWidth="112" strokeLinecap="round" strokeLinejoin="round" />
    <circle cx="688" cy="282" r="68" fill="var(--sig)" />
  </svg>
)
