import { useState } from 'react'
import { go, href, type Group, type Snapshot } from '../api'
import type { PageProps } from '../App'
import { COLOR, consumed, k1, lagStatus, mainTopic, n0, plural, sum, WORD } from '../data'
import { Back, ChartCard, CountCard, Head, Kpis, PartitionBars, Ranges, Segments } from '../parts'

export function Groups({ snap }: PageProps) {
  const [filter, setFilter] = useState<'all' | 'behind' | 'ok' | 'none'>('all')
  const groups = [...snap.groups].sort((a, b) => b.lag - a.lag)
  const shown = groups.filter((g) => filter === 'all' || lagStatus(g) === filter)

  return (
    <>
      <Head title="Consumer groups" sub={`${k1(sum(groups.map((g) => g.lag)))} messages waiting across ${plural(groups.length, 'group')}.`}>
        <Segments label="Status" options={[['all', 'All'], ['behind', 'Behind'], ['ok', 'Keeping up'], ['none', 'No members']]} value={filter} onChange={setFilter} />
      </Head>
      <div className="group-grid">
        {shown.map((g) => {
          const main = mainTopic(g)
          const s = lagStatus(g)
          return (
            <section className="card group-card" aria-label={g.name} key={g.name}>
              <div>
                <div className="line" style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 10 }}>
                  <a className="mono link grow ellipsis" style={{ fontSize: 15, fontWeight: 700, display: 'block' }} href={href('groups', g.name)}>{g.name}</a>
                  <b style={{ color: COLOR[s], whiteSpace: 'nowrap' }}>{WORD[s]}</b>
                </div>
                <div className="mute small">
                  reading <span className="mono">{main?.topic ?? 'nothing yet'}</span>
                  {g.topics.length > 1 && ` and ${g.topics.length - 1} more`}
                </div>
              </div>
              <div className="figures">
                {[[k1(g.lag), 'waiting'], [`${n0(g.rateOut)}/s`, 'read rate'], [g.members, 'consumers']].map(([v, label]) => (
                  <div key={label}>
                    <div className="big num">{v}</div>
                    <div className="mute small">{label}</div>
                  </div>
                ))}
              </div>
              <PartitionBars partitions={main?.partitions ?? []} behind={s === 'behind'} height={110} />
            </section>
          )
        })}
      </div>
      {!shown.length && <p className="mute">No groups match this filter.</p>}
    </>
  )
}

function pace(snap: Snapshot, g: Group) {
  if (g.stale) return 'The cluster cannot be reached, so these figures are old.'
  if (!g.members) return 'Nothing is reading this topic.'
  if (lagStatus(g) === 'ok') return 'Reading as fast as messages arrive.'
  const growth = arriving(snap, g) - g.rateOut
  return growth > 1 ? `The backlog grows by about ${n0(growth)} messages a second.` : 'Catching up.'
}

const arriving = (snap: Snapshot, g: Group) => sum(g.topics.map((t) => snap.topics.find((x) => x.name === t.topic)?.rateIn ?? 0))

const ago = (ts: number, now: number) => {
  const s = Math.max(0, now - ts)
  return s < 120 ? `${s} s ago` : s < 7200 ? `${Math.round(s / 60)} min ago` : `${Math.round(s / 3600)} h ago`
}

export function GroupDetail({ meta, cluster, snap, secs, setSecs, editAlert, name }: PageProps & { name: string }) {
  const g = snap.groups.find((x) => x.name === name)
  const back = <Back to={href('groups')}>Consumer groups</Back>
  if (!g)
    return (
      <>
        {back}
        <p className="mute">This group is not on the cluster.</p>
      </>
    )

  const s = lagStatus(g)
  const lagOf = (topic: string, id: number) => g.topics.find((t) => t.topic === topic)?.partitions.find((p) => p.id === id)?.lag ?? 0
  const notes = [
    g.rebalances !== null && `${plural(g.rebalances, 'rebalance')}${g.rebalanceMs !== null ? `, last took ${(g.rebalanceMs / 1000).toFixed(1)} s` : ''}.`,
    g.lastCommit !== null && `Last commit ${ago(g.lastCommit, snap.ts)}.`,
    g.commitRate !== null && `${+g.commitRate.toFixed(1)} commits a second.`,
  ].filter(Boolean)

  return (
    <>
      {back}
      <Head title={g.name} status={WORD[s]} color={COLOR[s]} sub={pace(snap, g)}>
        <Ranges hours={meta.retentionHours} value={secs} onChange={setSecs} />
        {meta.mode === 'flexi' && (
          <button type="button" className="btn" onClick={() => editAlert({ metric: 'group_lag', target: g.name, threshold: Math.max(100, Math.round(g.lag / 1000) * 1000) })}>
            Alert on this group
          </button>
        )}
      </Head>
      <Kpis
        items={[
          { name: 'Waiting', value: k1(g.lag), color: s === 'behind' ? 'var(--del)' : undefined },
          { name: 'Read rate', value: n0(g.rateOut), unit: '/s' },
          { name: 'Arriving', value: n0(arriving(snap, g)), unit: '/s' },
          { name: 'Consumers', value: g.members || 'None' },
          { name: 'Partitions', value: sum(g.topics.map((t) => t.partitions.length)) },
        ]}
      />
      <div className="cols">
        <ChartCard title="Messages waiting" cluster={cluster.id} secs={secs} lines={[{ name: 'Waiting', metric: `group.lag:${g.name}`, color: s === 'behind' ? 'var(--del)' : 'var(--acc)' }]} />
        <ChartCard title="Messages read a second" cluster={cluster.id} secs={secs} lines={[{ name: 'Read', metric: `group.rate_out:${g.name}`, color: 'var(--acc)' }]} />
        {g.topics.length > 0 && <CountCard title="Messages read" cluster={cluster.id} secs={secs} metric={`group.count:${g.name}`} now={consumed(snap, g)} />}
      </div>
      <div className="cols top-align">
        <div className="stack" style={{ flex: '1 1 440px' }}>
          {g.topics.map((t) => (
            <section className="card pad" aria-label={`Lag per partition of ${t.topic}`} key={t.topic} style={{ display: 'flex', flexDirection: 'column', gap: 14 }}>
              <div style={{ display: 'flex', flexWrap: 'wrap', justifyContent: 'space-between', alignItems: 'center', gap: '0 14px' }}>
                <h2>Lag per partition</h2>
                <button type="button" className="mono link" onClick={() => go('topics', t.topic)}>{t.topic}</button>
              </div>
              <PartitionBars partitions={t.partitions} behind={s === 'behind'} height={220} />
            </section>
          ))}
        </div>
        <section className="card clip" aria-label="Consumers" style={{ flex: '1 1 440px' }}>
          <div className="card-head"><h2>Consumers</h2></div>
          {g.consumers.length ? (
            <div className="scroll">
              <table className="t" style={{ minWidth: 480 }}>
                <thead>
                  <tr>
                    <th scope="col" style={{ width: '40%' }}>Consumer</th>
                    <th scope="col" style={{ width: '22%' }}>Host</th>
                    <th scope="col" className="r" style={{ width: '14%' }}>Waiting</th>
                    <th scope="col" style={{ width: '24%' }}>Partitions</th>
                  </tr>
                </thead>
                <tbody>
                  {g.consumers.map((c) => {
                    const parts = c.partitions.map((a) => (c.partitions.length > 1 ? `${a.topic}: ` : '') + a.partitions.join(', ')).join('; ')
                    return (
                      <tr key={c.id + c.host}>
                        <th scope="row" className="mono" title={c.id}>{c.id}</th>
                        <td className="mono">{c.host}</td>
                        <td className="r num">{k1(sum(c.partitions.flatMap((a) => a.partitions.map((p) => lagOf(a.topic, p)))))}</td>
                        <td className="num" title={parts}>{parts}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </div>
          ) : (
            <p className="empty-note">No consumer is connected, so nothing is reading this topic. Start a consumer with this group id to catch up.</p>
          )}
          {notes.length > 0 && <p className="empty-note small" style={{ borderTop: '1px solid var(--line)', paddingTop: 12 }}>{notes.join(' ')}</p>}
        </section>
      </div>
    </>
  )
}
