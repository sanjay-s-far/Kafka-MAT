import { useState } from 'react'
import type { PageProps } from '../App'
import { k1, scheduleText } from '../data'
import { Head, Segments, Switch } from '../parts'
import { alertView, firing, toggleAlert } from './alertRows'

const when = (ts: number) => {
  const d = new Date(ts * 1000)
  const time = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false })
  const day = d.toDateString() === new Date().toDateString() ? 'Today' : d.toLocaleDateString([], { day: 'numeric', month: 'short' })
  return `${day}, ${time}`
}

type Filter = 'All' | 'Firing' | 'Clear' | 'Waiting' | 'Off'

export default function Alerts({ meta, snap, alerts, editAlert, reloadAlerts }: PageProps) {
  const [filter, setFilter] = useState<Filter>('All')
  if (meta.mode !== 'flexi')
    return <Head title="Alerts" sub="Alerts need Flexi mode, which keeps history in PostgreSQL. Set mode to flexi in config.yaml and restart." />

  const rows = (alerts?.rules ?? []).map((r) => ({ ...r, view: alertView(snap, r) }))
  const shown = rows.filter((r) => filter === 'All' || r.view.state === filter)
  const count = firing(alerts)

  return (
    <>
      <Head title="Alerts" sub={`${count ? `${count} firing now. ` : rows.length ? (snap.stale ? 'Status unknown. ' : 'All clear. ') : ''}Each one is checked every ${meta.refreshSecs} seconds.`}>
        <Segments label="State" options={(['All', 'Firing', 'Clear', 'Waiting', 'Off'] as Filter[]).map((f) => [f, f])} value={filter} onChange={setFilter} />
      </Head>
      <section className="card clip" aria-label="Your alerts">
        <div className="scroll">
          <table className="t" style={{ minWidth: 900 }}>
            <thead>
              <tr>
                <th scope="col" style={{ width: '34%' }}>Alert</th>
                <th scope="col" style={{ width: '10%' }}>State</th>
                <th scope="col" className="r" style={{ width: '9%' }}>Now</th>
                <th scope="col" className="r" style={{ width: '12%' }}>Limit</th>
                <th scope="col" style={{ width: '19%' }}>Active</th>
                <th scope="col" style={{ width: '9%' }}>Severity</th>
                <th scope="col" style={{ width: '7%' }}>On</th>
              </tr>
            </thead>
            <tbody>
              {shown.map(({ rule, view }) => (
                <tr key={rule.id}>
                  <th scope="row">
                    <button type="button" className="link" onClick={() => editAlert(rule)} style={{ padding: '9px 0', display: 'block', width: '100%' }}>
                      <b className="ellipsis" style={{ display: 'block' }}>{rule.name}</b>
                      <span className="mute small ellipsis" style={{ display: 'block', fontWeight: 400 }}>{view.label} on {view.target}</span>
                      {view.failed && <span className="small error" style={{ display: 'block', fontWeight: 400, whiteSpace: 'normal' }}>{view.failed}</span>}
                    </button>
                  </th>
                  <td><b style={{ color: view.color }}>{view.state}</b></td>
                  <td className="r num">{view.now}</td>
                  <td className="r num mute">{view.limit}</td>
                  <td className="mute" title={scheduleText(rule.schedule)}>{scheduleText(rule.schedule)}</td>
                  <td style={{ textTransform: 'capitalize' }}>{rule.severity}</td>
                  <td><div style={{ display: 'flex' }}><Switch label={rule.name} checked={rule.enabled} onChange={() => toggleAlert(rule, reloadAlerts)} /></div></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!shown.length && (
          <p className="empty-note" style={{ paddingTop: 16, borderTop: '1px solid var(--line)' }}>
            {rows.length ? 'No alerts in this state.' : 'No alerts yet. Use New alert to create the first one.'}
          </p>
        )}
      </section>
      <section className="card clip" aria-label="History">
        <div className="card-head"><h2>History</h2></div>
        {alerts?.events.length ? (
          <div className="scroll">
            <table className="t" style={{ minWidth: 760 }}>
              <thead>
                <tr>
                  <th scope="col" style={{ width: '34%' }}>Alert</th>
                  <th scope="col" style={{ width: '19%' }}>What happened</th>
                  <th scope="col" className="r" style={{ width: '12%' }}>Value</th>
                  <th scope="col" style={{ width: '20%' }}>Time</th>
                  <th scope="col" style={{ width: '15%' }}>Sent to</th>
                </tr>
              </thead>
              <tbody>
                {alerts.events.map((e) => (
                  <tr key={`${e.rule}-${e.ts}-${e.state}`}>
                    <th scope="row" style={{ fontWeight: 500 }}>{e.name}</th>
                    <td><b style={{ color: e.state === 'resolved' ? 'var(--ok)' : 'var(--del)' }}>{e.state === 'resolved' ? 'Cleared' : 'Fired'}</b></td>
                    <td className="r num">{k1(e.value)}</td>
                    <td className="num mute">{when(e.ts)}</td>
                    <td className="mute">{e.to || '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="empty-note">Nothing has fired yet.</p>
        )}
      </section>
    </>
  )
}
