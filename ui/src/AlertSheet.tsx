import { useEffect, useState } from 'react'
import { api, usePoll, type Delivery, type Rule, type Snapshot } from './api'
import { COLOR, DAYS, METRICS, metricValue, n0, scheduleText } from './data'
import { Segments, Switch } from './parts'
import { Select } from './Select'

const SUBJECT = '[{{severity}}] {{alert}} is {{state}}'
const BODY = '{{alert}} is {{state}} on {{cluster}}.\n\n{{metric}} {{target}} is {{value}} (limit {{condition}} {{threshold}}).\n\nTime: {{time}}'
const zone = () => Intl.DateTimeFormat().resolvedOptions().timeZone

export function blankRule(cluster: string, snap?: Snapshot): Rule {
  const worst = snap && [...snap.groups].sort((a, b) => b.lag - a.lag)[0]
  return {
    id: '', cluster, name: '', enabled: true, severity: 'warning', metric: 'group_lag', target: worst?.name ?? '', op: '>', threshold: 10000,
    forSecs: 60, repeatMinutes: 0, notifyResolved: true, emailTo: [], webex: false, webexRoomId: '', subject: '', body: '', schedule: null,
  }
}

/** Starting limit and direction when the watched metric changes. */
const DEFAULTS: Record<string, [Rule['op'], number]> = {
  group_lag: ['>', 10000], group_members: ['<', 1], topic_rate_in: ['<', 100], under_replicated: ['>', 0],
  partition_lag: ['>', 5000], group_rate_out: ['<', 100], topic_bytes_in: ['<', 1000], offline_partitions: ['>', 0],
}

const targetsFor = (snap: Snapshot, metric: string) => {
  const on = METRICS[metric]?.on
  if (on === 'group') return snap.groups.map((g) => g.name)
  if (on !== 'topic') return []
  const topics = snap.topics.filter((t) => !t.internal).map((t) => t.name)
  // Missing replicas can also be watched across the whole cluster.
  return metric === 'under_replicated' ? [...topics, ''] : topics
}

const forLabel = (s: number) => (s < 120 ? `${s} s` : `${s / 60} min`)
const withCurrent = (list: number[], v: number) => (list.includes(v) ? list : [...list, v].sort((a, b) => a - b))

export default function AlertSheet({ start, snap, close, saved }: { start: Rule; snap: Snapshot; close: () => void; saved: () => void }) {
  const [rule, setRule] = useState(start)
  const [email, setEmail] = useState(start.emailTo.join(', '))
  const [byEmail, setByEmail] = useState(start.emailTo.length > 0)
  const [error, setError] = useState('')
  const [tested, setTested] = useState('')
  const [busy, setBusy] = useState(false)
  const settings = usePoll<{ emailReady: boolean; webexReady: boolean }>('/settings', 0)
  const put = (p: Partial<Rule>) => {
    setRule((r) => ({ ...r, ...p }))
    setError('')
  }

  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && close()
    addEventListener('keydown', onKey)
    return () => removeEventListener('keydown', onKey)
  }, [close])

  const metric = METRICS[rule.metric]
  const targets = targetsFor(snap, rule.metric)
  const autoName = `${metric.label} on ${rule.target || 'the cluster'}`
  const addresses = byEmail ? email.split(/[,;\s]+/).filter(Boolean) : []
  const full: Rule = {
    ...rule,
    name: rule.name.trim() || autoName,
    emailTo: addresses,
    webexRoomId: rule.webexRoomId.trim(),
    subject: rule.subject === SUBJECT ? '' : rule.subject,
    body: rule.body === BODY ? '' : rule.body,
  }

  const now = metricValue(snap, rule.metric, rule.target)
  const hit = now !== null && (rule.op === '>' ? now > rule.threshold : now < rule.threshold)
  const s = rule.schedule
  const editing = !!start.id

  const run = async (work: () => Promise<unknown>) => {
    setBusy(true)
    setError('')
    try {
      await work()
    } catch (e) {
      setError((e as Error).message)
    }
    setBusy(false)
  }
  const save = (e: React.FormEvent) => {
    e.preventDefault()
    if (byEmail && !addresses.length) return setError('Enter an email address, or turn email off')
    if (rule.webex && !full.webexRoomId) return setError('Enter the Webex Room ID, or turn Webex off')
    run(async () => {
      await api(editing ? `/alerts/${encodeURIComponent(rule.id)}` : '/alerts', { method: editing ? 'PUT' : 'POST', body: full })
      saved()
    })
  }
  const test = () =>
    run(async () => {
      setTested('Sending')
      const out = await api<Delivery[]>('/alerts/test', { method: 'POST', body: full }).finally(() => setTested(''))
      setTested(out.map((d) => (d.error ? `${d.channel} failed: ${d.error}` : `${d.channel} sent`)).join('. '))
    })

  return (
    <div className="scrim" onPointerDown={(e) => e.target === e.currentTarget && close()}>
      <form className="sheet" role="dialog" aria-modal="true" aria-label={editing ? 'Edit alert' : 'New alert'} onSubmit={save}>
        <div className="sheet-head">
          <h2>{editing ? 'Edit alert' : 'New alert'}</h2>
          <button type="button" className="round quiet" aria-label="Close" onClick={close}>
            <svg width="12" height="12" viewBox="0 0 10 10" aria-hidden="true" stroke="currentColor" strokeWidth="1.6">
              <path d="M1 1l8 8M9 1L1 9" />
            </svg>
          </button>
        </div>
        <label>
          Name
          <input className="field" autoFocus value={rule.name} placeholder={autoName} onChange={(e) => put({ name: e.target.value })} />
        </label>
        <div className="pair">
          <label>
            Watch
            <Select
              label="Watch"
              value={rule.metric}
              options={Object.entries(METRICS).map(([value, v]) => ({ value, label: v.label }))}
              onChange={(m) => {
                const next = targetsFor(snap, m)
                const [op, threshold] = DEFAULTS[m]
                put({ metric: m, op, threshold, target: next.includes(rule.target) ? rule.target : (next[0] ?? '') })
              }}
            />
          </label>
          <label>
            On
            <Select
              label="On"
              value={rule.target}
              disabled={metric.on === 'cluster'}
              options={(targets.includes(rule.target) ? targets : [rule.target, ...targets]).map((t) => ({ value: t, label: t || 'Whole cluster' }))}
              onChange={(target) => put({ target })}
            />
          </label>
          <label>
            When it goes
            <Select<Rule['op']> label="When it goes" value={rule.op} options={[{ value: '>', label: 'Above' }, { value: '<', label: 'Below' }]} onChange={(op) => put({ op })} />
          </label>
          <label>
            Limit
            <input className="field num" type="number" min="0" step="any" required value={Number.isNaN(rule.threshold) ? '' : rule.threshold} onChange={(e) => put({ threshold: e.target.valueAsNumber })} />
          </label>
          <label>
            And stays there for
            <Select label="And stays there for" value={rule.forSecs} options={withCurrent([30, 60, 300, 900], rule.forSecs).map((value) => ({ value, label: forLabel(value) }))} onChange={(forSecs) => put({ forSecs })} />
          </label>
          <label>
            Severity
            <Select<Rule['severity']>
              label="Severity"
              value={rule.severity}
              options={[{ value: 'info', label: 'Info' }, { value: 'warning', label: 'Warning' }, { value: 'critical', label: 'Critical' }]}
              onChange={(severity) => put({ severity })}
            />
          </label>
        </div>

        <div className="block">
          <div className="line">
            <b style={{ fontWeight: 500 }}>Schedule</b>
            <Segments
              label="Schedule"
              options={[['always', 'All the time'], ['hours', 'Set hours']]}
              value={s ? 'hours' : 'always'}
              onChange={(v) => put({ schedule: v === 'always' ? null : (s ?? { days: [true, true, true, true, true, false, false], from: '09:00', to: '18:00', tz: zone() }) })}
            />
          </div>
          {s && (
            <>
              <div className="days">
                {DAYS.map((d, i) => (
                  <button type="button" key={d} className="day" aria-label={d} aria-pressed={s.days[i]} onClick={() => put({ schedule: { ...s, days: s.days.map((v, j) => (j === i ? !v : v)) } })}>
                    {d.slice(0, 2)}
                  </button>
                ))}
              </div>
              <div className="pair">
                <label className="sm">
                  From
                  <input className="field num" type="time" required value={s.from} onChange={(e) => put({ schedule: { ...s, from: e.target.value } })} />
                </label>
                <label className="sm">
                  Until
                  <input className="field num" type="time" required value={s.to} onChange={(e) => put({ schedule: { ...s, to: e.target.value } })} />
                </label>
              </div>
              <span className="mute small">Times are in {s.tz}.</span>
            </>
          )}
        </div>

        <div className="block">
          <b style={{ fontWeight: 500 }}>Send to</b>
          <div className="line">
            <span style={{ flex: '0 0 56px' }}>Email</span>
            <input
              className="field"
              aria-label="Email address"
              type="email"
              multiple
              value={email}
              placeholder="name@company.com"
              onChange={(e) => {
                setEmail(e.target.value)
                setByEmail(true)
                setError('')
              }}
            />
            <Switch label="Send by email" checked={byEmail} onChange={() => setByEmail(!byEmail)} />
          </div>
          <div className="line">
            <span style={{ flex: '0 0 56px' }}>Webex</span>
            <input
              className="field"
              aria-label="Webex Room ID"
              value={rule.webexRoomId}
              placeholder="Room ID"
              onChange={(e) => put({ webexRoomId: e.target.value, webex: true })}
            />
            <Switch label="Send by Webex" checked={rule.webex} onChange={() => put({ webex: !rule.webex })} />
          </div>
          {rule.webex && <span className="mute small">Add the bot to the room first, so it can post there.</span>}
          {settings.data && !settings.data.webexReady && rule.webex && <span className="small" style={{ color: 'var(--warn)' }}>The Webex bot is not set up on the server yet. Set webex.bot_token in config.yaml to deliver it.</span>}
          {settings.data && !settings.data.emailReady && addresses.length > 0 && <span className="small" style={{ color: 'var(--warn)' }}>Email is not set up on the server yet. Set email.smtp_url in config.yaml to deliver it.</span>}
        </div>

        <div className="pair">
          <label>
            Send again
            <Select
              label="Send again"
              value={rule.repeatMinutes}
              options={withCurrent([0, 15, 60], rule.repeatMinutes).map((value) => ({ value, label: value === 0 ? 'Only once' : value === 60 ? 'Every hour' : `Every ${value} min` }))}
              onChange={(repeatMinutes) => put({ repeatMinutes })}
            />
          </label>
          <div className="line" style={{ height: 40 }}>
            <b style={{ fontWeight: 500 }}>Tell me when it clears</b>
            <Switch label="Tell me when it clears" checked={rule.notifyResolved} onChange={() => put({ notifyResolved: !rule.notifyResolved })} />
          </div>
        </div>

        <details>
          <summary>Message</summary>
          <div className="block" style={{ paddingTop: 10 }}>
            <input className="field mono" aria-label="Subject" value={rule.subject || SUBJECT} onChange={(e) => put({ subject: e.target.value })} />
            <textarea className="field mono" aria-label="Body" value={rule.body || BODY} onChange={(e) => put({ body: e.target.value })} />
            <div className="line">
              <span className="mute small" role="status">{tested}</span>
              <button type="button" className="btn" onClick={test} disabled={busy}>Send a test</button>
            </div>
          </div>
        </details>

        <div aria-live="polite" className="preview">
          <b style={{ color: snap.stale || hit ? COLOR.behind : COLOR.ok }}>{snap.stale ? 'Cannot tell while the cluster is unreachable' : hit ? 'This would fire now' : 'This would stay clear now'}</b>
          <div className="mute">
            {autoName} is {now === null ? 'not reported' : n0(now)}. {scheduleText(s)}.
          </div>
        </div>
        {error && <p className="error" role="alert">{error}</p>}
        <div className="actions">
          <button type="submit" className="btn pri" disabled={busy}>{editing ? 'Save changes' : 'Create alert'}</button>
          {editing && (
            <button
              type="button"
              className="btn danger"
              disabled={busy}
              onClick={() =>
                run(async () => {
                  await api(`/alerts/${encodeURIComponent(rule.id)}`, { method: 'DELETE' })
                  saved()
                })
              }
            >
              Delete
            </button>
          )}
        </div>
      </form>
    </div>
  )
}
