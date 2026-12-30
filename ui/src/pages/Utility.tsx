import { useState } from 'react'
import { api, href, useJob, usePoll, zipOf, type Cluster, type Job, type Snapshot } from '../api'
import type { PageProps } from '../App'
import { n0, plural, readers, size, sum } from '../data'
import { Bar, Head, Kpis, Segments } from '../parts'
import { Select } from '../Select'
import { FORMATS, hand, save, when, type Content, type Format, type Item } from '../dump'

/** An arrow out of a tray to send, and into it to receive. */
export const UTILITIES: [string, string, string][] = [
  ['publisher', 'Publisher', 'M12 15V4M7.5 8.5L12 4l4.5 4.5M4 15v5h16v-5'],
  ['consumer', 'Consumer', 'M12 4v11M7.5 10.5L12 15l4.5-4.5M4 15v5h16v-5'],
]

type By = 'topic' | 'group'
const BY: [By, string][] = [['topic', 'Topic'], ['group', 'Consumer group']]
const options = (names: string[]) => names.map((value) => ({ value, label: value }))
const ownTopics = (snap: Snapshot) => snap.topics.filter((t) => !t.internal).map((t) => t.name)
/** Topics that start with an underscore belong to Kafka or tools beside it, such as the Schema Registry. The server refuses them too. */
const writable = (names: string[]) => names.filter((t) => !t.startsWith('_'))
const activeGroups = (snap: Snapshot) => snap.groups.filter((g) => g.topics.length).map((g) => g.name)
const topicsOf = (snap: Snapshot, group: string) => snap.groups.find((g) => g.name === group)?.topics.map((t) => t.topic) ?? []
const at = (cluster: Cluster, path: string) => `/clusters/${encodeURIComponent(cluster.id)}${path}`
const seconds = (ms: number) => (ms < 60_000 ? `${(ms / 1000).toFixed(ms < 10_000 ? 2 : 1)} s` : `${Math.floor(ms / 60_000)} min ${Math.round((ms % 60_000) / 1000)} s`)

type Many = 'one' | 'several' | 'file'
const MANY: [Many, string][] = [['one', 'One message'], ['several', 'Several messages'], ['file', 'From a file']]
type Encoding = 'text' | 'json' | 'schema'

type Header = { name: string; value: string }
type Sent = { topic: string; partition: number; offset: number; at: number }
type Picked = { file: File; messages: number; sample: string }

/** Counts the lines that hold something, as the server does. Works on bytes, since the text of a large file may not fit in one string. */
async function inspect(file: File): Promise<Picked> {
  const bytes = new Uint8Array(await file.arrayBuffer())
  let messages = 0
  let filled = false
  for (const b of bytes) {
    if (b === 10) {
      messages += +filled
      filled = false
    } else if (b !== 32 && b !== 13 && b !== 9) filled = true
  }
  const sample = new TextDecoder().decode(bytes.subarray(0, 4000)).split('\n').slice(0, 3).map((l) => (l.length > 300 ? l.slice(0, 300) + '…' : l)).join('\n')
  return { file, messages: messages + +filled, sample }
}

export function Publisher({ cluster, snap }: PageProps) {
  const [by, setBy] = useState<By>('topic')
  const [group, setGroup] = useState('')
  const [topic, setTopic] = useState('')
  const [partition, setPartition] = useState(-1)
  const bulk = useJob(`kmat.publish.${cluster.id}`)
  // Back on the page while many are being published, or afterwards: show how that went.
  const [many, setMany] = useState<Many>(bulk.running ? 'file' : 'one')
  const [encoding, setEncoding] = useState<Encoding>('text')
  const [subject, setSubject] = useState('')
  const [key, setKey] = useState('')
  const [keyField, setKeyField] = useState('')
  const [value, setValue] = useState('')
  const [lines, setLines] = useState('')
  const [picked, setPicked] = useState<Picked>()
  const [headers, setHeaders] = useState<Header[]>([])
  const [sent, setSent] = useState<Sent[]>([])
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const registry = cluster.schemaRegistry && cluster.kind !== 'demo'
  const subjects = usePoll<string[]>(registry ? at(cluster, '/schemas') : null, 60)

  const topics = writable(by === 'topic' ? ownTopics(snap) : topicsOf(snap, group))
  const partitions = snap.topics.find((t) => t.name === topic)?.partitions ?? []
  const readBy = topic ? readers(snap, topic).map((g) => g.name) : []
  const pickTopic = (t: string) => {
    setTopic(t)
    setPartition(-1)
    // The usual name for the schema of a topic's messages.
    setSubject(subjects.data?.includes(`${t}-value`) ? `${t}-value` : '')
  }
  const header = (i: number, change: Partial<Header>) => setHeaders(headers.map((h, j) => (j === i ? { ...h, ...change } : h)))
  const count = many === 'one' ? +!!value : many === 'file' ? (picked?.messages ?? 0) : lines.split('\n').filter((l) => l.trim()).length

  const publish = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setError('')
    try {
      if (many === 'one') {
        const done = await api<{ partition: number; offset: number }>(at(cluster, '/publish'), {
          method: 'POST',
          body: { topic, partition: partition < 0 ? null : partition, key: key || null, value, headers: headers.map((h) => [h.name, h.value]), format: encoding, subject },
        })
        setSent((s) => [{ ...done, topic, at: Date.now() }, ...s].slice(0, 20))
      } else {
        const q = new URLSearchParams({ topic, format: encoding })
        if (partition >= 0) q.set('partition', String(partition))
        if (encoding === 'schema') q.set('subject', subject)
        if (encoding !== 'text' && keyField) q.set('keyField', keyField)
        bulk.follow()
        bulk.follow(await api<Job>(at(cluster, `/publish/bulk?${q}`), { method: 'POST', raw: many === 'file' ? picked!.file : lines }))
      }
    } catch (e) {
      setError((e as Error).message)
    }
    setBusy(false)
  }

  const running = bulk.running
  const label = running ? 'Publishing' : busy ? 'Sending' : `Publish${many === 'one' || !count ? '' : ` ${plural(count, 'message')}`}${topic ? ` to ${topic}` : ''}`

  return (
    <>
      <Head title="Publisher" sub={`Send messages to a topic on ${cluster.name}.`}>
        <Segments
          label="How many"
          options={MANY}
          value={many}
          onChange={(m) => {
            setMany(m)
            setError('')
            if (m === 'one' && !bulk.running) bulk.follow()
          }}
        />
      </Head>
      {!cluster.allowPublish && (
        <div className="banner note">Publishing is off for this cluster. To turn it on, set allow_publish to true for it in config.yaml and restart Kafka MAT.</div>
      )}
      <div className="cols top-align">
        <form className="card form" aria-label="Message" style={{ flex: '1.6 1 420px' }} onSubmit={publish}>
          <div className="line">
            <b style={{ fontWeight: 500 }}>Send to</b>
            <Segments
              label="Send to"
              options={BY}
              value={by}
              onChange={(v) => {
                setBy(v)
                setGroup('')
                pickTopic('')
              }}
            />
          </div>
          <div className="pair">
            {by === 'group' && (
              <label>
                Consumer group
                <Select
                  label="Consumer group"
                  value={group}
                  options={options(activeGroups(snap))}
                  onChange={(g) => {
                    const its = writable(topicsOf(snap, g))
                    setGroup(g)
                    pickTopic(its.length === 1 ? its[0] : '')
                  }}
                />
              </label>
            )}
            <label>
              {by === 'group' ? 'Topic it reads' : 'Topic'}
              <Select label="Topic" value={topic} disabled={by === 'group' && !group} options={options(topics)} onChange={pickTopic} />
            </label>
            <label>
              Partition
              <Select
                label="Partition"
                value={partition}
                disabled={!topic}
                options={[{ value: -1, label: 'Automatic' }, ...partitions.map((p) => ({ value: p.id, label: `Partition ${p.id}` }))]}
                onChange={setPartition}
              />
            </label>
            <label>
              Format
              <Select<Encoding>
                label="Format"
                value={encoding}
                options={[
                  { value: 'text', label: 'Plain text' },
                  { value: 'json', label: 'JSON' },
                  ...(registry ? [{ value: 'schema' as const, label: 'Avro, Protobuf or JSON Schema' }] : []),
                ]}
                onChange={setEncoding}
              />
            </label>
            {encoding === 'schema' && (
              <label>
                Schema
                <Select label="Schema" value={subject} options={options(subjects.data ?? [])} onChange={setSubject} />
              </label>
            )}
            {many === 'one' ? (
              <label>
                Key (optional)
                <input className="field mono" value={key} onChange={(e) => setKey(e.target.value)} />
              </label>
            ) : (
              encoding !== 'text' && (
                <label>
                  Field to use as key (optional)
                  <input className="field mono" value={keyField} placeholder="orderId" onChange={(e) => setKeyField(e.target.value.trim())} />
                </label>
              )
            )}
          </div>
          {topic && (
            <p className="mute small">
              {readBy.length ? `Kafka delivers to topics, so every group reading this one gets ${many === 'one' ? 'the message' : 'them'}: ${readBy.join(', ')}.` : 'No consumer group reads this topic yet.'}
            </p>
          )}

          {many === 'one' && (
            <label>
              Message
              <textarea className="field mono tall" required spellCheck={false} value={value} placeholder={'{"id": 1, "status": "created"}'} onChange={(e) => setValue(e.target.value)} />
            </label>
          )}
          {many === 'several' && (
            <label>
              Messages, one on each line
              <textarea className="field mono tall" required spellCheck={false} value={lines} placeholder={'{"id": 1, "status": "created"}\n{"id": 2, "status": "paid"}'} onChange={(e) => setLines(e.target.value)} />
            </label>
          )}
          {many === 'file' && (
            <>
              <div className="drop">
                <label className="btn">
                  <input
                    type="file"
                    className="hidden"
                    aria-label="File with messages"
                    accept=".txt,.json,.jsonl,.ndjson,.csv,.log,text/*,application/json"
                    onChange={(e) => {
                      const file = e.target.files?.[0]
                      // Otherwise choosing the same file again, once it was corrected, would do nothing.
                      e.target.value = ''
                      setError('')
                      if (file) inspect(file).then(setPicked, () => setError('This file cannot be read'))
                    }}
                  />
                  {picked ? 'Choose another file' : 'Choose a file'}
                </label>
                {picked ? (
                  <span role="status"><b>{picked.file.name}</b>, {size(picked.file.size).join(' ')}, {plural(picked.messages, 'message')}</span>
                ) : (
                  <span className="mute">Each line becomes one message. Up to 500,000 lines or 128 MB.</span>
                )}
              </div>
              {picked && <pre className="sample mono" aria-label="First lines of the file">{picked.sample}</pre>}
            </>
          )}

          {many === 'one' && (
            <div className="block">
              <div className="line">
                <b style={{ fontWeight: 500 }}>Headers</b>
                <button type="button" className="btn tiny" onClick={() => setHeaders([...headers, { name: '', value: '' }])}>Add header</button>
              </div>
              {headers.map((h, i) => (
                <div key={i} className="line">
                  <input className="field mono" aria-label={`Header ${i + 1} name`} required placeholder="Name" value={h.name} onChange={(e) => header(i, { name: e.target.value })} />
                  <input className="field mono" aria-label={`Header ${i + 1} value`} placeholder="Value" value={h.value} onChange={(e) => header(i, { value: e.target.value })} />
                  <button type="button" className="btn tiny" aria-label={`Remove header ${i + 1}`} onClick={() => setHeaders(headers.filter((_, j) => j !== i))}>Remove</button>
                </div>
              ))}
            </div>
          )}
          <p className="mute small">
            {encoding === 'text' && 'Sent as typed. '}
            {encoding === 'json' && 'Checked to be JSON, then sent as typed. '}
            {encoding === 'schema' && <>Write JSON. It is checked against the newest version of the schema and sent in the schema's format. <a className="link" style={{ minHeight: 0 }} href={href('schemas')}>See the schemas</a>. </>}
            {many !== 'one' && encoding !== 'text' && 'If any line is wrong, nothing is sent. '}
            Published messages cannot be taken back.
          </p>
          {(error || bulk.error) && <p className="error" role="alert">{error || bulk.error}</p>}
          <div className="actions">
            <button type="submit" className="btn pri" disabled={busy || running || !cluster.allowPublish || !topic || !count || (encoding === 'schema' && !subject)}>
              <span className="ellipsis">{label}</span>
            </button>
          </div>
        </form>

        {many === 'one' ? (
          <section className="card clip" aria-label="Published" aria-live="polite" style={{ flex: '1 1 280px' }}>
            <div className="card-head"><h2>Published</h2></div>
            {!sent.length && <p className="empty-note">Messages you publish are listed here until you leave the page.</p>}
            {sent.map((s) => (
              <div key={`${s.topic}-${s.partition}-${s.offset}-${s.at}`} className="record">
                <div className="mono ellipsis" title={s.topic}>{s.topic}</div>
                <div className="num mute small">Stored in partition {s.partition}, offset {n0(s.offset)}, {when(s.at)}</div>
                <ReadState snap={snap} sent={s} />
              </div>
            ))}
          </section>
        ) : (
          <section className="card" aria-label="Result" style={{ flex: '1 1 320px' }}>
            <div className="card-head"><h2>Result</h2></div>
            {bulk.job ? <Delivery job={bulk.job} snap={snap} /> : <p className="empty-note">Shows how many messages Kafka has stored, how fast, and how many your consumer groups have read.</p>}
          </section>
        )}
      </div>
    </>
  )
}

function ReadState({ snap, sent }: { snap: Snapshot; sent: Sent }) {
  const groups = readers(snap, sent.topic)
  if (!groups.length) return null
  const done = groups.filter((g) => g.topics.some((t) => t.topic === sent.topic && t.partitions.some((p) => p.id === sent.partition && p.committed > sent.offset)))
  return <div className="small" style={{ color: done.length === groups.length ? 'var(--ok)' : 'var(--mute)' }}>{done.length ? `Read by ${done.map((g) => g.name).join(', ')}` : 'Not read by a consumer group yet'}</div>
}

/** What happened to a bulk publish: first whether Kafka has it, then whether the consumers have read it. */
function Delivery({ job, snap }: { job: Job; snap: Snapshot }) {
  const all = job.status === 'done' && !job.failed && job.done === job.total
  const headline = job.status === 'running' ? `${n0(job.done)} of ${n0(job.total)} stored` : all ? `All ${n0(job.total)} messages are stored in Kafka` : `${n0(job.done)} of ${n0(job.total)} messages were stored`
  // Other producers can write in between, so the offsets of this batch are counted by share.
  const read = readers(snap, job.name).map((g) => {
    const topic = g.topics.find((t) => t.topic === job.name)
    const done = job.partitions.map((r) => {
      const next = topic?.partitions.find((p) => p.id === r.id)?.committed ?? 0
      const share = Math.min(1, Math.max(0, (next - r.first) / (r.last - r.first + 1)))
      return share === 1 ? r.count : Math.floor(r.count * share)
    })
    return { group: g, done: sum(done) }
  })
  return (
    <div className="job pad">
      <div className="block" role="status">
        <b style={{ color: all ? 'var(--ok)' : job.status === 'running' ? undefined : 'var(--del)' }}>{headline}</b>
        <Bar label="Stored in Kafka" part={job.total ? job.done / job.total : 0} color={all ? 'var(--ok)' : undefined} />
      </div>
      {job.error && <p className="error">{job.error}</p>}
      {job.reasons.map((r) => <p key={r} className="error small">{r}</p>)}
      <Kpis
        items={[
          { name: 'Time', value: seconds(job.ms) },
          { name: 'Speed', value: n0(job.perSecond), unit: '/s' },
          { name: 'Refused', value: n0(job.failed), color: job.failed ? 'var(--del)' : undefined },
        ]}
      />
      {job.status !== 'running' && job.partitions.length > 0 && (
        <>
          <div className="block">
            <h2>Read by your consumers</h2>
            {!read.length && <p className="mute">No consumer group reads this topic yet.</p>}
            {read.map(({ group, done }) => (
              <div key={group.name} className="reader">
                <div className="line">
                  <a className="mono ellipsis" href={href('groups', group.name)}>{group.name}</a>
                  <span className="num small" style={{ color: done === job.done ? 'var(--ok)' : 'var(--mute)', flex: 'none' }}>
                    {done === job.done ? 'All read' : `${n0(done)} of ${n0(job.done)}`}
                  </span>
                </div>
                <Bar label={`Read by ${group.name}`} part={done / job.done} color={done === job.done ? 'var(--ok)' : undefined} />
              </div>
            ))}
            {read.some((r) => r.done < job.done) && <p className="mute small">{read.some((r) => r.group.members) ? 'Updates every 10 seconds.' : 'No consumer is running, so nothing is read for now.'}</p>}
          </div>
          <table className="t">
            <thead>
              <tr>
                <th scope="col">Partition</th>
                <th scope="col" className="r">Messages</th>
                <th scope="col" className="r">First offset</th>
                <th scope="col" className="r">Last offset</th>
              </tr>
            </thead>
            <tbody>
              {job.partitions.map((p) => (
                <tr key={p.id}>
                  <th scope="row" className="num">{p.id}</th>
                  <td className="r num">{n0(p.count)}</td>
                  <td className="r num">{n0(p.first)}</td>
                  <td className="r num">{n0(p.last)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  )
}

type From = 'committed' | 'latest' | 'beginning' | 'time'
type Next = { topic: string; partition: number; offset: number }
/** `unmarked` is where the group continues once the file is saved. */
type Loaded = { messages: Item[]; stopped: 'limit' | 'size' | 'time' | null; name: string; unmarked?: { group: string; next: Next[] } }

const STOPPED = {
  limit: 'There are more messages after these. Raise the limit to get them.',
  size: 'Reading stopped at 64 MB. There are more messages after these.',
  time: 'Reading stopped after 30 seconds. There may be more messages after these.',
}
const ZIP_STOPPED = {
  limit: STOPPED.limit,
  size: 'Reading stopped at 2 GB. There are more messages after these.',
  time: 'Reading stopped after 10 minutes. There may be more messages after these.',
}
const SHOWN = 50
/** Up to here the page shows the messages and saves one file. Above it, the server packs a zip file. */
const ON_PAGE = 25_000

export function Consumer({ cluster, snap }: PageProps) {
  const [by, setBy] = useState<By>('topic')
  const [group, setGroup] = useState('')
  const [topic, setTopic] = useState('')
  const [from, setFrom] = useState<From>('latest')
  const [since, setSince] = useState('')
  const [limit, setLimit] = useState(1000)
  const [after, setAfter] = useState<'keep' | 'advance'>('keep')
  const [format, setFormat] = useState<Format>('jsonl')
  const [loaded, setLoaded] = useState<Loaded>()
  const [moved, setMoved] = useState('')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const zip = useJob(`kmat.export.${cluster.id}`)
  const ready = by === 'topic' ? !!topic : !!group
  const large = limit > ON_PAGE
  const unread = by === 'group' && from === 'committed'
  const advance = unread && after === 'advance'
  const running = snap.groups.find((g) => g.name === group)?.members ?? 0

  const read = async (e: React.FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setError('')
    setMoved('')
    setLoaded(undefined)
    zip.follow()
    // The server refuses this too, but only after the messages were read.
    if (advance && running) {
      setError(`${group} has ${plural(running, 'consumer')} running. Only they can mark messages as read, so stop them first, or choose to keep the messages for the group.`)
      return setBusy(false)
    }
    const what = { from, limit, ...(topic && { topic }), ...(by === 'group' && { group }), ...(from === 'time' && { since: new Date(since).getTime() }) }
    try {
      if (large) zip.follow(await api<Job>(at(cluster, '/export'), { method: 'POST', body: { ...what, format, advance } }))
      else {
        const q = new URLSearchParams(Object.entries(what).map(([k, v]) => [k, String(v)]))
        const got = await api<Pick<Loaded, 'messages' | 'stopped'>>(at(cluster, `/read?${q}`))
        const shown: Loaded = { ...got, name: [group, topic].filter(Boolean).join('-') }
        if (advance && got.messages.length) {
          const next = new Map<string, Next>()
          for (const m of got.messages) {
            const k = `${m.topic}/${m.partition}`
            next.set(k, { topic: m.topic, partition: m.partition, offset: Math.max(next.get(k)?.offset ?? 0, m.offset + 1) })
          }
          shown.unmarked = { group, next: [...next.values()] }
        }
        setLoaded(shown)
      }
    } catch (e) {
      setError((e as Error).message)
    }
    setBusy(false)
  }

  const download = async (l: Loaded) => {
    save(l.messages, format, l.name)
    if (!l.unmarked) return
    const { group, next } = l.unmarked
    setBusy(true)
    setError('')
    try {
      await api(at(cluster, `/groups/${encodeURIComponent(group)}/advance`), { method: 'POST', body: next })
      setMoved(`Marked as read for ${group}.`)
      setLoaded({ ...l, unmarked: undefined })
    } catch (e) {
      setError(`Not marked as read: ${(e as Error).message}`)
    }
    setBusy(false)
  }

  const froms: { value: From; label: string }[] = [
    ...(by === 'group' ? [{ value: 'committed' as const, label: 'Not read by the group yet' }] : []),
    { value: 'latest', label: 'Latest messages' },
    { value: 'beginning', label: 'Oldest messages' },
    { value: 'time', label: 'Since a time' },
  ]
  const packing = zip.running

  return (
    <>
      <Head title="Consumer" sub={`Read messages from ${cluster.name} and save them to a file.`} />
      <form className="card form" aria-label="What to read" onSubmit={read}>
        <div className="line">
          <b style={{ fontWeight: 500 }}>Read from</b>
          <Segments
            label="Read from"
            options={BY}
            value={by}
            onChange={(v) => {
              setBy(v)
              setGroup('')
              setTopic('')
              setFrom(v === 'group' ? 'committed' : 'latest')
            }}
          />
        </div>
        <div className="fields">
          {by === 'group' && (
            <label>
              Consumer group
              <Select
                label="Consumer group"
                value={group}
                options={options(activeGroups(snap))}
                onChange={(g) => {
                  setGroup(g)
                  setTopic('')
                }}
              />
            </label>
          )}
          <label>
            Topic
            {by === 'group' ? (
              <Select label="Topic" value={topic} disabled={!group} options={[{ value: '', label: 'All topics it reads' }, ...options(topicsOf(snap, group))]} onChange={setTopic} />
            ) : (
              <Select label="Topic" value={topic} options={options(ownTopics(snap))} onChange={setTopic} />
            )}
          </label>
          <label>
            Which messages
            <Select label="Which messages" value={from} options={froms} onChange={setFrom} />
          </label>
          {from === 'time' && (
            <label>
              Since
              <input className="field num" type="datetime-local" required value={since} onChange={(e) => setSince(e.target.value)} />
            </label>
          )}
          <label>
            At most
            <Select label="At most" value={limit} options={[100, 1000, 10000, 25000, 50000, 100000, 200000, 500000].map((value) => ({ value, label: plural(value, 'message') }))} onChange={setLimit} />
          </label>
          {unread && (
            <label>
              Afterwards
              <Select
                label="Afterwards"
                value={after}
                disabled={!cluster.allowPublish}
                options={[{ value: 'keep', label: 'Keep them for the group' }, { value: 'advance', label: 'Mark them as read' }]}
                onChange={setAfter}
              />
            </label>
          )}
          {large && (
            <label>
              File format
              <Select label="File format" value={format} options={FORMATS.map(([value, label]) => ({ value, label }))} onChange={setFormat} />
            </label>
          )}
        </div>
        <div className="line">
          <span className="mute small">
            {advance
              ? `${group || 'The group'} will not receive these messages any more once you download them. They stay on the topic for other groups. The group's consumers must be stopped${running ? `, and ${running} are running now` : ''}.`
              : 'The messages stay on the topic, and no group moves, so your applications still get every one of them.'}
            {large && ' More than 25,000 messages come as a zip file, with 25,000 in each file inside.'}
          </span>
          <button type="submit" className="btn pri" disabled={busy || packing || !ready}>{busy || packing ? 'Reading' : large ? 'Create zip file' : 'Read messages'}</button>
        </div>
        {(error || zip.error) && <p className="error" role="alert">{error || zip.error}</p>}
      </form>

      {zip.job && <ZipFile key={zip.job.id} job={zip.job} follow={zip.follow} />}

      {loaded && (
        <section className="card clip" aria-label="Messages">
          <div className="card-head" style={{ padding: '12px 20px' }}>
            <div role="status">
              <h2>{loaded.messages.length ? plural(loaded.messages.length, 'message') : 'No messages found'}</h2>
              <span className="mute small">{[loaded.stopped && STOPPED[loaded.stopped], loaded.unmarked && `Not marked as read yet. ${loaded.unmarked.group} moves when you download the file.`, moved].filter(Boolean).join(' ')}</span>
            </div>
            {!!loaded.messages.length && (
              <div className="line wrap">
                <Segments label="File format" options={FORMATS} value={format} onChange={setFormat} />
                <button type="button" className="btn pri" disabled={busy} onClick={() => download(loaded)}>{loaded.unmarked ? 'Download and mark as read' : 'Download file'}</button>
              </div>
            )}
          </div>
          {loaded.messages.length > SHOWN && <p className="empty-note">Showing the newest {SHOWN}. The file has all of them, oldest first.</p>}
          <div style={{ maxHeight: 480, overflow: 'auto' }}>
            {loaded.messages.slice(-SHOWN).reverse().map((m) => (
              <div key={`${m.topic}-${m.partition}-${m.offset}`} className="record">
                <div className="num mute small line">
                  <span>{m.topic}, partition {m.partition}, offset {n0(m.offset)}{m.key && `, key ${brief(m.key)}`}{m.value?.schema && `, ${m.value.schema.kind} ${m.value.schema.id}`}</span>
                  <span>{when(m.ts)}</span>
                </div>
                {m.headers.length > 0 && <div className="mute small">Headers: {m.headers.map(([k, v]) => `${k}=${v ? brief(v) : ''}`).join(', ')}</div>}
                <div className="mono">{m.value ? brief(m.value) : <span className="mute">Empty value</span>}</div>
              </div>
            ))}
          </div>
        </section>
      )}
    </>
  )
}

function ZipFile({ job, follow }: { job: Job; follow: (j: Job) => void }) {
  const { files = [], bytes = 0, stopped, advanced, advanceError } = job.details
  // Kept, so that it can be saved again after the server has deleted its copy.
  const [file, setFile] = useState<Blob>()
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')
  const act = async (what: string, work: () => Promise<void>) => {
    setBusy(what)
    setError('')
    await work().catch((e) => setError(e.message))
    setBusy('')
  }
  /** Tells the server that the file has arrived. It deletes its copy and moves the group, if that was asked for. */
  const confirm = async () => follow(await api<Job>(`/jobs/${job.id}/saved`, { method: 'POST' }))
  const download = async () => {
    const whole = file ?? (await zipOf(job))
    setFile(whole)
    hand(whole, `${job.name}.zip`)
    if (!job.downloaded) await confirm()
  }
  const headline =
    job.status === 'failed' ? 'The zip file could not be made' : job.status === 'running' ? `${n0(job.done)} messages packed` : job.done ? `${plural(job.done, 'message')} in ${plural(files.length, 'file')}` : 'No messages found'
  return (
    <section className="card" aria-label="Zip file">
      <div className="card-head" style={{ padding: '12px 20px' }}>
        <div role="status">
          <h2>{headline}</h2>
          <span className="mute small">
            {job.downloaded
              ? `Downloaded, and deleted from the server.${advanced ? ` Marked as read for ${advanced}.` : ''}`
              : job.ready
                ? `${size(bytes).join(' ')}, made in ${seconds(job.ms)}, ${n0(job.perSecond)} messages a second.${stopped ? ` ${ZIP_STOPPED[stopped]}` : ''}`
                : job.status === 'done' && !!job.done
                  ? 'No longer on the server, because it was not downloaded in time or newer files needed the space. Create it again.'
                  : ''}
          </span>
        </div>
        <div className="line">
          {advanceError && <button type="button" className="btn" disabled={!!busy} onClick={() => act('Marking', confirm)}>Mark as read</button>}
          {!!job.done && (job.ready || file) && (
            <button type="button" className={job.downloaded ? 'btn' : 'btn pri'} disabled={!!busy} onClick={() => act('Downloading', download)}>
              {busy || (job.downloaded ? 'Save again' : 'Download zip file')}
            </button>
          )}
        </div>
      </div>
      <div className="job pad" style={{ paddingTop: 0 }}>
        {job.status === 'running' && <Bar label="Messages packed" part={job.done / job.total} />}
        {(error || job.error || advanceError) && <p className="error" role="alert">{error || (job.error ?? `Not marked as read: ${advanceError}`)}</p>}
        {files.length > 0 && (
          <table className="t">
            <thead>
              <tr>
                <th scope="col">File</th>
                <th scope="col" className="r">Messages</th>
              </tr>
            </thead>
            <tbody>
              {files.map((f) => (
                <tr key={f.file}>
                  <th scope="row" className="mono">{f.file}</th>
                  <td className="r num">{n0(f.messages)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </section>
  )
}

/** Shortened for the screen. The file keeps the whole text. */
const brief = (c: Content) => (c.base64 ? 'Binary, ' : '') + (c.text.length > 2000 ? c.text.slice(0, 2000) + '…' : c.text)
