import { useState } from 'react'
import { usePoll } from '../api'
import type { PageProps } from '../App'
import { plural } from '../data'
import { Head, Segments } from '../parts'

type Version = { version: number; id: number; schema: string; schemaType?: string }
type Field = { name: string; type: unknown; default?: unknown }

export function useCopy() {
  const [copied, setCopied] = useState(false)
  return {
    label: copied ? 'Copied' : 'Copy',
    copy: (text: string) =>
      navigator.clipboard?.writeText(text).then(() => {
        setCopied(true)
        setTimeout(() => setCopied(false), 1600)
      }),
  }
}

const parse = (schema: string) => {
  try {
    return JSON.parse(schema)
  } catch {
    return null
  }
}
const typeName = (t: unknown): string => (typeof t === 'string' ? t : Array.isArray(t) ? t.map(typeName).join(' or ') : ((t as { type?: string; name?: string })?.name ?? (t as { type?: string })?.type ?? 'object'))

/** Colours JSON keys, strings and punctuation. */
function tokens(line: string) {
  const out: [string, string][] = []
  for (const m of line.matchAll(/("(?:[^"\\]|\\.)*")(\s*:)?|([^"]+)/g)) {
    if (m[1]) {
      out.push([m[2] ? 't-k' : 't-s', m[1]])
      if (m[2]) out.push(['t-p', m[2]])
    } else out.push(['t-p', m[3]])
  }
  return out
}

export default function Schemas({ cluster }: PageProps) {
  const base = `/clusters/${encodeURIComponent(cluster.id)}/schemas`
  const subjects = usePoll<string[]>(base, 60)
  const [picked, setPicked] = useState('')
  const subject = subjects.data?.includes(picked) ? picked : subjects.data?.[0]

  return (
    <>
      <Head title="Schemas" sub="The shape of the messages on each topic, version by version." />
      {subjects.error && <div className="banner">{subjects.error}</div>}
      {subjects.data && !subjects.data.length && (
        <p className="mute">{cluster.schemaRegistry ? 'The registry has no subjects yet.' : 'This cluster has no schema registry. Set KAFKA_SCHEMA_REGISTRY_URL for it in configuration.json.'}</p>
      )}
      {!!subjects.data?.length && subject && (
        <div className="cols top-align">
          <div className="subjects">
            {subjects.data.map((s) => (
              <Subject key={s} name={s} path={`${base}/${encodeURIComponent(s)}`} active={s === subject} pick={() => setPicked(s)} />
            ))}
          </div>
          <Detail key={subject} path={`${base}/${encodeURIComponent(subject)}`} />
        </div>
      )}
    </>
  )
}

function Subject({ name, path, active, pick }: { name: string; path: string; active: boolean; pick: () => void }) {
  const versions = usePoll<Version[]>(path, 0)
  return (
    <button type="button" className="row" aria-pressed={active} onClick={pick}>
      <span className="grow">
        <span className="mono ellipsis" title={name}>{name}</span>
        <span className="small mute" style={{ fontWeight: 400 }}>{versions.data ? plural(versions.data.length, 'version') : ' '}</span>
      </span>
    </button>
  )
}

function Detail({ path }: { path: string }) {
  const versions = usePoll<Version[]>(path, 60)
  const [picked, setPicked] = useState<number>()
  const { label, copy } = useCopy()
  const list = versions.data
  const at = list?.findIndex((v) => v.version === picked) ?? -1
  const i = at >= 0 ? at : (list?.length ?? 0) - 1
  const v = list?.[i]
  if (!v) return <p className="mute" style={{ flex: '3 1 480px' }}>{versions.error ?? 'Loading'}</p>

  const json = parse(v.schema)
  const fields: Field[] | undefined = json?.fields
  const before: Field[] | undefined = i > 0 ? parse(list![i - 1].schema)?.fields : undefined
  const text = json ? JSON.stringify(json, null, 2) : v.schema
  const change = (f: Field) => {
    if (!before) return 'First version'
    const old = before.find((x) => x.name === f.name)
    return !old ? 'Added' : JSON.stringify(old) === JSON.stringify(f) ? 'Unchanged' : 'Changed'
  }
  const removed = fields && before?.filter((x) => !fields.some((f) => f.name === x.name))

  return (
    <div className="stack" style={{ flex: '3 1 480px' }}>
      <section className="card clip" aria-label="Fields">
        <div className="card-head" style={{ padding: '12px 20px' }}>
          <h2>Fields</h2>
          <span className="grow mute">{(v.schemaType ?? 'AVRO') === 'AVRO' ? 'Avro' : v.schemaType === 'PROTOBUF' ? 'Protobuf' : 'JSON Schema'}, schema ID {v.id}</span>
          <Segments label="Version" options={list!.map((x) => [x.version, `Version ${x.version}`])} value={v.version} onChange={setPicked} />
        </div>
        {fields ? (
          <div className="scroll">
            <table className="t" style={{ minWidth: 480 }}>
              <thead>
                <tr>
                  <th scope="col" style={{ width: '30%' }}>Field</th>
                  <th scope="col" style={{ width: '20%' }}>Type</th>
                  <th scope="col" style={{ width: '20%' }}>Default</th>
                  <th scope="col" style={{ width: '30%' }}>Since the last version</th>
                </tr>
              </thead>
              <tbody>
                {fields.map((f) => (
                  <tr key={f.name}>
                    <th scope="row" className="mono">{f.name}</th>
                    <td className="mono">{typeName(f.type)}</td>
                    <td className="mono mute">{f.default === undefined ? 'None' : typeof f.default === 'string' ? f.default : JSON.stringify(f.default)}</td>
                    <td><b style={{ color: change(f) === 'Added' || change(f) === 'Changed' ? 'var(--acc)' : 'var(--mute)' }}>{change(f)}</b></td>
                  </tr>
                ))}
                {removed?.map((f) => (
                  <tr key={f.name}>
                    <th scope="row" className="mono mute">{f.name}</th>
                    <td className="mono mute">{typeName(f.type)}</td>
                    <td />
                    <td><b style={{ color: 'var(--del)' }}>Removed</b></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <p className="empty-note">Fields are listed for Avro records. See the definition below.</p>
        )}
      </section>
      <section className="card clip" aria-label="Definition">
        <div className="card-head" style={{ padding: '10px 20px', borderBottom: '1px solid var(--line)' }}>
          <h2>Definition</h2>
          <button type="button" className="btn" onClick={() => copy(text)}>{label}</button>
        </div>
        <div className="mono code">
          {text.split('\n').map((line, n) => (
            <div key={n}>
              <span aria-hidden="true" className="ln">{n + 1}</span>
              <span className="src">
                {tokens(line).map(([c, t], k) => <span key={k} className={c}>{t}</span>)}
              </span>
            </div>
          ))}
        </div>
      </section>
    </div>
  )
}
