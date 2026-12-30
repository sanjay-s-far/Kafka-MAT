import { useState } from 'react'
import { api, go, href, type Topic } from '../api'
import type { PageProps } from '../App'
import { COLOR, health, k1, kept, lagStatus, missing, n0, plural, readers, size, sum, WORD, written } from '../data'
import { Back, ChartCard, CountCard, Head, Kpis, Ranges, Segments, Switch } from '../parts'

const sized = (n: number | null, per = '') => size(n, per).join(' ').trim()

export function TopicTable({ topics }: { topics: Topic[] }) {
  return (
    <table className="t">
      <thead>
        <tr>
          <th scope="col" style={{ width: '29%' }}>Topic</th>
          <th scope="col" className="r" style={{ width: '15%' }}>Messages in</th>
          <th scope="col" className="r" style={{ width: '14%' }}>Bytes in</th>
          <th scope="col" className="r" style={{ width: '13%' }}>Partitions</th>
          <th scope="col" className="r" style={{ width: '12%' }}>Log size</th>
          <th scope="col" className="r" style={{ width: '17%' }}>Replicas missing</th>
        </tr>
      </thead>
      <tbody>
        {topics.map((t) => (
          <tr key={t.name}>
            <th scope="row"><a className="mono link" href={href('topics', t.name)}>{t.name}</a></th>
            <td className="r num">{n0(t.rateIn)}/s</td>
            <td className="r num">{sized(t.bytesIn, '/s')}</td>
            <td className="r num">{t.partitions.length}</td>
            <td className="r num">{sized(t.logSize)}</td>
            <td className="r num" style={missing(t) ? { color: 'var(--del)', fontWeight: 600 } : undefined}>{missing(t)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  )
}

export function Topics({ snap }: PageProps) {
  const [internal, setInternal] = useState(false)
  const [filter, setFilter] = useState<'all' | 'missing' | 'unread'>('all')
  const real = snap.topics.filter((t) => !t.internal)
  const shown = (internal ? snap.topics : real).filter((t) => filter === 'all' || (filter === 'missing' ? missing(t) > 0 : !readers(snap, t.name).length))

  return (
    <>
      <Head title="Topics" sub={`${plural(real.length, 'topic')} on ${plural(sum(real.map((t) => t.partitions.length)), 'partition')}, ${n0(sum(real.map((t) => t.rateIn)))} messages a second.`}>
        <div className="line" style={{ display: 'flex', alignItems: 'center', gap: 10, fontWeight: 500 }}>
          Internal topics <Switch label="Show internal topics" checked={internal} onChange={() => setInternal(!internal)} />
        </div>
        <Segments label="Health" options={[['all', 'All'], ['missing', 'Missing a replica'], ['unread', 'Not read']]} value={filter} onChange={setFilter} />
      </Head>
      <section className="card clip" aria-label="Topic list">
        <div className="scroll">
          <table className="t" style={{ minWidth: 900 }}>
            <thead>
              <tr>
                <th scope="col" style={{ width: '20%' }}>Topic</th>
                <th scope="col" className="r" style={{ width: '10%' }}>Messages in</th>
                <th scope="col" className="r" style={{ width: '10%' }}>Bytes in</th>
                <th scope="col" className="r" style={{ width: '12%' }}>Messages kept</th>
                <th scope="col" className="r" style={{ width: '9%' }}>Log size</th>
                <th scope="col" className="r" style={{ width: '9%' }}>Partitions</th>
                <th scope="col" style={{ width: '15%' }}>Read by</th>
                <th scope="col" style={{ width: '15%' }}>Health</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((t) => {
                const by = readers(snap, t.name).map((g) => g.name).join(', ') || 'None'
                return (
                  <tr key={t.name}>
                    <th scope="row"><a className="mono link" href={href('topics', t.name)}>{t.name}</a></th>
                    <td className="r num">{n0(t.rateIn)}/s</td>
                    <td className="r num">{sized(t.bytesIn, '/s')}</td>
                    <td className="r num">{k1(kept(t))}</td>
                    <td className="r num">{sized(t.logSize)}</td>
                    <td className="r num">{t.partitions.length}</td>
                    <td className="mono mute" title={by}>{by}</td>
                    <td><b style={{ color: health(t).color }}>{health(t).status}</b></td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
        {!shown.length && <p className="empty-note" style={{ paddingTop: 14, borderTop: '1px solid var(--line)' }}>No topics match this filter.</p>}
      </section>
    </>
  )
}

type Message = { partition: number; offset: number; ts: number | null; key: string | null; value: string | null }

export function TopicDetail({ meta, cluster, snap, secs, setSecs, editAlert, name }: PageProps & { name: string }) {
  const [messages, setMessages] = useState<Message[]>()
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const t = snap.topics.find((x) => x.name === name)
  const back = <Back to={href('topics')}>Topics</Back>
  if (!t)
    return (
      <>
        {back}
        <p className="mute">This topic is not on the cluster.</p>
      </>
    )

  const gone = missing(t)
  const copies = Math.max(0, ...t.partitions.map((p) => p.replicas.length))
  const by = readers(snap, t.name)
  const [bytes, bytesUnit] = size(t.bytesIn, '/s')
  const [log, logUnit] = size(t.logSize)
  const extra = [
    t.bytesOut !== null && `${sized(t.bytesOut, '/s')} read out`,
    t.produceRate !== null && `${k1(t.produceRate)} produce requests a second`,
    t.fetchRate !== null && `${k1(t.fetchRate)} fetch requests a second`,
  ].filter(Boolean)

  const load = async () => {
    setBusy(true)
    setError('')
    try {
      setMessages(await api(`/clusters/${encodeURIComponent(cluster.id)}/topics/${encodeURIComponent(t.name)}/messages?limit=10`))
    } catch (e) {
      setError((e as Error).message)
    }
    setBusy(false)
  }

  return (
    <>
      {back}
      <Head title={t.name} {...health(t)} sub={`${plural(t.partitions.length, 'partition')}, ${copies} ${copies === 1 ? 'copy' : 'copies'} of each. ${k1(kept(t))} messages kept.`}>
        <Ranges hours={meta.retentionHours} value={secs} onChange={setSecs} />
        {meta.mode === 'flexi' && !t.internal && (
          <button type="button" className="btn" onClick={() => editAlert({ metric: 'topic_rate_in', target: t.name, op: '<', threshold: Math.round(t.rateIn / 2) })}>
            Alert on this topic
          </button>
        )}
      </Head>
      <Kpis
        items={[
          { name: 'Messages in', value: n0(t.rateIn), unit: '/s' },
          { name: 'Bytes in', value: bytes, unit: bytesUnit },
          { name: 'Messages kept', value: k1(kept(t)) },
          { name: 'Log size', value: log, unit: logUnit },
          { name: 'Replicas missing', value: gone, unit: `of ${t.partitions.length}`, color: gone ? 'var(--del)' : undefined },
        ]}
      />
      {extra.length > 0 && <p className="mute small">{extra.join(', ')}.</p>}
      {!t.internal && (
        <div className="cols">
          <ChartCard title="Messages a second" cluster={cluster.id} secs={secs} lines={[{ name: 'Produced', metric: `topic.rate_in:${t.name}`, color: 'var(--acc)' }]} />
          <CountCard title="Messages published" cluster={cluster.id} secs={secs} metric={`topic.count:${t.name}`} now={written(snap, t.name)} />
        </div>
      )}
      <div className="cols top-align">
        <section className="card clip" aria-label="Partitions" style={{ flex: '1.4 1 480px' }}>
          <div className="card-head"><h2>Partitions</h2></div>
          <div className="scroll">
            <table className="t" style={{ minWidth: 560 }}>
              <thead>
                <tr>
                  <th scope="col" style={{ width: '15%' }}>Partition</th>
                  <th scope="col" className="r" style={{ width: '13%' }}>Leader</th>
                  <th scope="col" className="r" style={{ width: '17%' }}>Replicas</th>
                  <th scope="col" className="r" style={{ width: '17%' }}>In sync</th>
                  <th scope="col" className="r" style={{ width: '19%' }}>First offset</th>
                  <th scope="col" className="r" style={{ width: '19%' }}>Next offset</th>
                </tr>
              </thead>
              <tbody>
                {t.partitions.map((p) => (
                  <tr key={p.id}>
                    <th scope="row" className="num">{p.id}</th>
                    <td className="r">{p.leader < 0 ? 'None' : `broker-${p.leader}`}</td>
                    <td className="r num">{p.replicas.join(', ')}</td>
                    <td className="r num" style={p.isr.length < p.replicas.length ? { color: 'var(--del)' } : undefined}>{p.isr.join(', ')}</td>
                    <td className="r num">{p.start < 0 ? '—' : n0(p.start)}</td>
                    <td className="r num">{p.end < 0 ? '—' : n0(p.end)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
        <div className="stack" style={{ flex: '1 1 340px' }}>
          <section className="card pad" aria-label="Read by">
            <h2>Read by</h2>
            {by.map((g) => (
              <div key={g.name} style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', justifyContent: 'space-between', gap: '0 14px' }}>
                <button type="button" className="mono link" onClick={() => go('groups', g.name)}>{g.name}</button>
                <span className="num mute">{k1(sum(g.topics.filter((x) => x.topic === t.name).flatMap((x) => x.partitions.map((p) => p.lag))))} waiting</span>
                <b style={{ color: COLOR[lagStatus(g)] }}>{WORD[lagStatus(g)]}</b>
              </div>
            ))}
            {!by.length && <p className="mute" style={{ marginTop: 6 }}>No consumer group reads this topic.</p>}
          </section>
          <section className="card clip" aria-label="Latest messages">
            <div className="card-head" style={{ padding: '12px 20px' }}>
              <h2>Latest messages</h2>
              <button type="button" className="btn" onClick={load} disabled={busy}>{busy ? 'Loading' : messages ? 'Load again' : 'Load messages'}</button>
            </div>
            {error && <p className="empty-note error">{error}</p>}
            {!messages && !error && <p className="empty-note">Messages are read only when you ask, so opening this page adds no load to the cluster.</p>}
            {messages && !messages.length && <p className="empty-note">This topic has no messages.</p>}
            <div style={{ maxHeight: 420, overflow: 'auto' }}>
              {messages?.map((m) => (
                <div key={`${m.partition}-${m.offset}`} style={{ borderTop: '1px solid var(--line)', padding: '10px 20px' }}>
                  <div className="num mute small" style={{ display: 'flex', justifyContent: 'space-between', gap: 10 }}>
                    <span>Partition {m.partition}, offset {m.offset}{m.key !== null && `, key ${m.key}`}</span>
                    <span>{m.ts ? new Date(m.ts).toLocaleTimeString([], { hour12: false }) : ''}</span>
                  </div>
                  <div className="mono" style={{ overflowWrap: 'anywhere' }}>{m.value ?? <span className="mute">Empty value</span>}</div>
                </div>
              ))}
            </div>
          </section>
        </div>
      </div>
    </>
  )
}
