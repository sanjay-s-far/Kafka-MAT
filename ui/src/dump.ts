/** Turns messages into a file and hands it to the browser to save. */

/** Text, or base64 when the bytes are not text. With a schema, the text is the decoded message as JSON. */
export type Content = { text: string; base64: boolean; schema?: { kind: string; id: number } }
export type Item = {
  topic: string
  partition: number
  offset: number
  ts: number | null
  key: Content | null
  value: Content | null
  headers: [string, Content | null][]
}

export type Format = 'jsonl' | 'json' | 'csv'
export const FORMATS: [Format, string][] = [['jsonl', 'JSON Lines'], ['json', 'JSON'], ['csv', 'CSV']]
const TYPES: Record<Format, string> = { jsonl: 'application/x-ndjson', json: 'application/json', csv: 'text/csv' }

export const when = (ts: number | null) => (ts === null ? '' : new Date(ts).toLocaleString([], { hour12: false }))

/** Producers choose the timestamp, so it can be outside what a date can hold. */
const iso = (ts: number | null) => {
  if (ts === null) return null
  const d = new Date(ts)
  return Number.isNaN(d.getTime()) ? String(ts) : d.toISOString()
}

/** The encoding fields appear only on binary content, the schema only where one was used. `server/src/jobs.rs` writes the same layout. */
const plain = (m: Item) => ({
  topic: m.topic,
  partition: m.partition,
  offset: m.offset,
  timestamp: iso(m.ts),
  key: m.key?.text ?? null,
  ...(m.key?.base64 && { keyEncoding: 'base64' }),
  value: m.value?.text ?? null,
  ...(m.value?.base64 && { valueEncoding: 'base64' }),
  ...(m.value?.schema && { valueSchema: m.value.schema }),
  headers: m.headers.map(([name, v]) => ({ name, value: v?.text ?? null, ...(v?.base64 && { encoding: 'base64' }) })),
})

const cell = (v: unknown) => {
  const s = v === null || v === undefined ? '' : String(v)
  return /[",\r\n]/.test(s) ? `"${s.replaceAll('"', '""')}"` : s
}
const COLUMNS = ['topic', 'partition', 'offset', 'timestamp', 'key', 'keyEncoding', 'value', 'valueEncoding', 'headers'] as const

/** Pieces rather than one string, which could be too long for the browser. */
export function lines(items: Item[], format: Format): string[] {
  if (format === 'jsonl') return items.map((m) => JSON.stringify(plain(m)) + '\n')
  if (format === 'json') return ['[\n', ...items.map((m, i) => JSON.stringify(plain(m)) + (i < items.length - 1 ? ',\n' : '\n')), ']\n']
  return [
    COLUMNS.join(',') + '\r\n',
    ...items.map((m) => {
      const row: Record<string, unknown> = { ...plain(m), headers: m.headers.length ? JSON.stringify(plain(m).headers) : '' }
      return COLUMNS.map((c) => cell(row[c])).join(',') + '\r\n'
    }),
  ]
}

export const save = (items: Item[], format: Format, name: string) =>
  hand(new Blob(lines(items, format), { type: TYPES[format] }), `${name}-${new Date().toISOString().slice(0, 19).replace(/[-:]/g, '')}.${format}`)

/** Gives a file to the browser to save. */
export function hand(file: Blob, name: string) {
  const url = URL.createObjectURL(file)
  const a = document.createElement('a')
  a.href = url
  a.download = name.replace(/[^\w.-]+/g, '_')
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), 60_000)
}
