import { useState } from 'react'
import { go } from '../api'
import type { PageProps } from '../App'
import { COLOR, k1, lagStatus, mainTopic, missing, n0, plural, readers, scheduleText, size, sum, WORD } from '../data'
import { ChartCard, Head, Kpis, PartitionBars, Ranges, Switch } from '../parts'
import { alertView, firing, toggleAlert } from './alertRows'
import { TopicTable } from './Topics'

const FLOW_ROWS = 12

export default function Overview({ meta, cluster, snap, alerts, secs, setSecs, editAlert, reloadAlerts }: PageProps) {
  const [picked, setPicked] = useState('')
  const [tab, setTab] = useState<'groups' | 'topics'>('groups')
  const topics = snap.topics.filter((t) => !t.internal)
  const groups = [...snap.groups].sort((a, b) => b.lag - a.lag)
  const sel = groups.find((g) => g.name === picked) ?? groups[0]
  // A group nobody uses right now is only behind when messages wait for it.
  const slow = groups.filter((g) => lagStatus(g) !== 'ok' && (g.members || g.lag || g.stale)).length
  const gone = sum(topics.map(missing))
  const copies = sum(topics.map((t) => t.partitions.length))
  const bytesIn = topics.some((t) => t.bytesIn !== null) ? sum(topics.map((t) => t.bytesIn ?? 0)) : null
  const [bytes, bytesUnit] = size(bytesIn, '/s')
  const count = firing(alerts)

  // Each topic beside the groups that read it, the furthest behind first.
  const flow = topics
    .flatMap((t) => {
      const by = readers(snap, t.name)
      return by.length ? by.map((g) => ({ t, g: g as (typeof by)[number] | undefined })) : [{ t, g: undefined }]
    })
    .sort((a, b) => b.t.rateIn - a.t.rateIn)

  return (
    <>
      <Head
        title={snap.stale ? 'Cluster status is unknown' : !groups.length ? 'No consumer groups yet' : slow ? `${slow} of ${plural(groups.length, 'consumer group')} ${slow === 1 ? 'is' : 'are'} falling behind` : 'Every consumer group is keeping up'}
        sub={
          <>
            {plural(snap.brokers.length, 'broker')}, {plural(topics.length, 'topic')}, {plural(groups.length, 'consumer group')}.{' '}
            {gone > 0 && <b style={{ color: 'var(--del)' }}>{gone === 1 ? '1 partition is' : `${gone} partitions are`} missing a replica.</b>}
          </>
        }
      >
        <Ranges hours={meta.retentionHours} value={secs} onChange={setSecs} />
      </Head>

      <Kpis
        items={[
          { name: 'Messages in', value: n0(sum(topics.map((t) => t.rateIn))), unit: '/s' },
          { name: 'Messages read', value: n0(sum(groups.map((g) => g.rateOut))), unit: '/s' },
          { name: 'Waiting', value: k1(sum(groups.map((g) => g.lag))), color: groups.some((g) => lagStatus(g) === 'behind') ? 'var(--del)' : undefined },
          { name: 'Bytes in', value: bytes, unit: bytesUnit },
          { name: 'Active consumers', value: n0(sum(groups.map((g) => g.members))) },
          { name: 'Replicas missing', value: gone, unit: `of ${n0(copies)}`, color: gone ? 'var(--del)' : undefined },
        ]}
      />

      <div className="cols">
        <section aria-label="Live flow" className="card" style={{ flex: '1.75 1 480px', padding: '18px 20px 20px' }}>
          <h2>Live flow</h2>
          <div className="flow-head">
            <span>Topic</span>
            <span>Read by</span>
          </div>
          <div className="flow">
            {flow.slice(0, FLOW_ROWS).map(({ t, g }) => {
              const on = !!g && g.name === sel?.name
              const pick = () => (g ? setPicked(g.name) : go('topics', t.name))
              return (
                <div className="flow-row" key={t.name + (g?.name ?? '')}>
                  <button type="button" className="node" aria-pressed={on} onClick={() => go('topics', t.name)}>
                    <span className="mono ellipsis">{t.name}</span>
                    <span className="num mute small">{n0(t.rateIn)}/s</span>
                  </button>
                  {g ? (
                    <button type="button" className="node" aria-pressed={on} onClick={pick}>
                      <span className="mono ellipsis grow">{g.name}</span>
                      <b className="small" style={{ color: COLOR[lagStatus(g)], whiteSpace: 'nowrap' }}>{WORD[lagStatus(g)]}</b>
                      <span className="num small" style={{ flex: '0 0 44px', textAlign: 'right' }}>{k1(g.lag)}</span>
                    </button>
                  ) : (
                    <div className="node none">No consumer group</div>
                  )}
                </div>
              )
            })}
          </div>
          {flow.length > FLOW_ROWS && (
            <p className="mute small" style={{ marginTop: 10 }}>
              The {FLOW_ROWS} busiest are shown. <a className="link" href="#/topics">See all topics</a>
            </p>
          )}
        </section>

        <section aria-label="Alerts" className="card" style={{ flex: '1 1 320px', display: 'flex', flexDirection: 'column' }}>
          <div className="card-head" style={{ padding: '18px 20px 12px' }}>
            <h2>Alerts</h2>
            <b style={{ color: count || (snap.stale && alerts?.rules.length) ? 'var(--del)' : alerts?.rules.length ? 'var(--ok)' : 'var(--mute)' }}>{count ? `${count} firing` : alerts?.rules.length ? (snap.stale ? 'Unknown' : 'All clear') : ''}</b>
          </div>
          <div className="alert-list">
            {[...(alerts?.rules ?? [])].sort((a, b) => +b.state.firing - +a.state.firing).map(({ rule, state }) => {
              const v = alertView(snap, { rule, state })
              return (
                <div className="alert-item" key={rule.id}>
                  <button type="button" onClick={() => editAlert(rule)} aria-label={`Edit ${rule.name}`}>
                    <b>{rule.name}</b>
                    <span className="mute small">{v.label} {v.limit} on {v.target}</span>
                    <span className="small">
                      <b style={{ color: v.color }}>{v.state}</b> <span className="mute">{v.state === 'Firing' ? `at ${v.now}. ` : ''}{scheduleText(rule.schedule)}</span>
                    </span>
                  </button>
                  <Switch label={rule.name} checked={rule.enabled} onChange={() => toggleAlert(rule, reloadAlerts)} />
                </div>
              )
            })}
            {!alerts?.rules.length && (
              <p className="empty-note">{meta.mode === 'flexi' ? 'No alerts yet. Use New alert to be told when something falls behind.' : 'Alerts need Flexi mode.'}</p>
            )}
          </div>
        </section>
      </div>

      <div className="cols">
        <ChartCard
          title="Messages a second"
          cluster={cluster.id}
          secs={secs}
          raise
          lines={[
            { name: 'Produced', metric: 'cluster.rate_in', color: 'var(--acc)' },
            { name: 'Consumed', metric: 'cluster.rate_out', color: 'var(--ink)' },
          ]}
        />
        <ChartCard title="Messages waiting" cluster={cluster.id} secs={secs} lines={[{ name: 'All groups', metric: 'cluster.lag', color: groups.some((g) => lagStatus(g) === 'behind') ? 'var(--del)' : 'var(--acc)' }]} />
      </div>

      <div className="cols">
        <section aria-label="Groups and topics" className="card clip" style={{ flex: '1.75 1 480px' }}>
          <div className="tabs">
            {([['groups', 'Consumer groups', groups.length], ['topics', 'Topics', topics.length]] as const).map(([id, name, n]) => (
              <button type="button" key={id} className="tab" aria-pressed={tab === id} onClick={() => setTab(id)}>
                {name} <span className="num mute">{n}</span>
              </button>
            ))}
          </div>
          <div className="scroll">
            {tab === 'topics' ? (
              <TopicTable topics={topics} />
            ) : (
              <table className="t">
                <thead>
                  <tr>
                    <th scope="col" style={{ width: '25%' }}>Group</th>
                    <th scope="col" style={{ width: '18%' }}>Status</th>
                    <th scope="col" className="r" style={{ width: '12%' }}>Waiting</th>
                    <th scope="col" style={{ width: '17%' }}>Per partition</th>
                    <th scope="col" className="r" style={{ width: '13%' }}>Read rate</th>
                    <th scope="col" className="r" style={{ width: '15%' }}>Consumers</th>
                  </tr>
                </thead>
                <tbody>
                  {groups.map((g) => {
                    const lags = g.topics.flatMap((t) => t.partitions.map((p) => p.lag))
                    const max = Math.max(1, ...lags)
                    return (
                      <tr key={g.name} className={g.name === sel?.name ? 'on' : undefined}>
                        <th scope="row">
                          <button type="button" className="mono link" onClick={() => setPicked(g.name)} onDoubleClick={() => go('groups', g.name)}>{g.name}</button>
                        </th>
                        <td><b style={{ color: COLOR[lagStatus(g)] }}>{WORD[lagStatus(g)]}</b></td>
                        <td className="r num">{k1(g.lag)}</td>
                        <td>
                          <div aria-hidden="true" className="spark">
                            {lags.map((l, i) => (
                              <i key={i} style={{ height: Math.max(2, (l / max) * 24), background: COLOR[lagStatus(g)] }} />
                            ))}
                          </div>
                        </td>
                        <td className="r num">{n0(g.rateOut)}/s</td>
                        <td className="r num">{g.members || 'None'}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            )}
          </div>
        </section>

        <section aria-label="Lag per partition" className="card pad" style={{ flex: '1 1 320px', display: 'flex', flexDirection: 'column', justifyContent: 'space-between', gap: 14 }}>
          <div>
            <h2>Lag per partition</h2>
            {sel && (
              <div className="mute small">
                <a className="mono link" style={{ color: 'var(--ink)', minHeight: 0 }} href={`#/groups/${encodeURIComponent(sel.name)}`}>{sel.name}</a> reading{' '}
                <span className="mono">{mainTopic(sel)?.topic ?? 'nothing yet'}</span>
              </div>
            )}
          </div>
          {sel && <PartitionBars partitions={mainTopic(sel)?.partitions ?? []} behind={lagStatus(sel) === 'behind'} height={200} />}
        </section>
      </div>
    </>
  )
}
