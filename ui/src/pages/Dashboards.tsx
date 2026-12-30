import { useRef, useState } from 'react'
import { go } from '../api'
import type { PageProps } from '../App'
import { ON_TOPIC, type Board, type Boards, type Kind, type Widget } from '../boards'
import { consumed, k1, lagStatus, mainTopic, plural, written } from '../data'
import { Chart, CountChart, Head, PartitionBars, Plus, Ranges } from '../parts'
import { Select } from '../Select'

const KINDS: Record<Kind, string> = {
  lag: 'Lag chart',
  flow: 'Produced and read',
  read: 'Messages read',
  parts: 'Lag per partition',
  number: 'Single number',
  traffic: 'Traffic chart',
  published: 'Messages published',
}

type Props = PageProps & { boards: Boards; id?: string; edit: boolean; setEdit: (e: boolean) => void }

export default function Dashboards({ meta, cluster, snap, secs, setSecs, boards, id, edit, setEdit }: Props) {
  const [kind, setKind] = useState<Kind>('lag')
  const [target, setTarget] = useState('')
  const dragged = useRef('')

  if (!boards.ready) return <p className="mute">{boards.note || 'Loading dashboards'}</p>
  const board: Board | undefined = boards.boards.find((b) => b.id === id) ?? boards.boards[0]
  if (!board) return null

  const targets = ON_TOPIC.includes(kind) ? snap.topics.filter((t) => !t.internal).map((t) => t.name) : snap.groups.map((g) => g.name)
  const picked = targets.includes(target) ? target : targets[0]
  const widgets = board.widgets
  const save = (next: Widget[]) => boards.save({ ...board, widgets: next })
  const drop = (onto: string) => {
    const from = widgets.find((w) => w.id === dragged.current)
    if (!from || from.id === onto) return
    const at = widgets.findIndex((w) => w.id === onto)
    const rest = widgets.filter((w) => w.id !== from.id)
    rest.splice(at, 0, from)
    save(rest)
  }

  return (
    <>
      <Head
        title={board.name || 'Untitled'}
        sub={boards.note || (widgets.length ? plural(widgets.length, 'widget') + (edit ? '. Drag one to move it.' : '') : 'No widgets yet')}
      >
        <Ranges hours={meta.retentionHours} value={secs} onChange={setSecs} />
        <button type="button" className={edit ? 'btn pri' : 'btn'} onClick={() => setEdit(!edit)}>{edit ? 'Done' : 'Edit'}</button>
      </Head>

      {edit && (
        <div className="card edit-bar">
          <label style={{ flex: '1 1 180px' }}>
            Dashboard name
            <input className="field" value={board.name} onChange={(e) => boards.save({ ...board, name: e.target.value })} />
          </label>
          <label style={{ flex: '1 1 150px' }}>
            Widget
            <Select<Kind> label="Widget" value={kind} options={Object.entries(KINDS).map(([value, label]) => ({ value: value as Kind, label }))} onChange={setKind} />
          </label>
          <label style={{ flex: '1 1 170px' }}>
            For
            <Select label="For" value={picked ?? ''} options={targets.map((t) => ({ value: t, label: t }))} onChange={setTarget} />
          </label>
          <button type="button" className="btn pri" disabled={!picked} onClick={() => save([...widgets, { id: Date.now().toString(36), kind, target: picked }])}>
            <Plus />
            Add widget
          </button>
          <button
            type="button"
            className="btn danger"
            onClick={() => {
              if (!confirm(`Delete the dashboard "${board.name}"?`)) return
              if (boards.boards.length < 2) return save([])
              boards.remove(board.id)
              setEdit(false)
              go('dashboards')
            }}
          >
            Delete dashboard
          </button>
        </div>
      )}

      <div className="widgets">
        {widgets.map((w) => (
          <section
            key={w.id}
            className={w.wide ? 'card widget wide' : 'card widget'}
            aria-label={`${w.target} ${KINDS[w.kind]}`}
            draggable={edit}
            onDragStart={() => (dragged.current = w.id)}
            onDragOver={(e) => edit && e.preventDefault()}
            onDrop={(e) => {
              e.preventDefault()
              drop(w.id)
            }}
          >
            <div className="widget-head">
              <h2 className="ellipsis">
                <a href={`#/${ON_TOPIC.includes(w.kind) ? 'topics' : 'groups'}/${encodeURIComponent(w.target)}`}>{w.target}</a>
              </h2>
              <span className="grow mute small ellipsis">{KINDS[w.kind]}</span>
              {edit && (
                <>
                  <button type="button" className="btn tiny" onClick={() => save(widgets.map((x) => (x.id === w.id ? { ...x, wide: !x.wide } : x)))}>
                    {w.wide ? 'Half width' : 'Full width'}
                  </button>
                  <button type="button" className="btn tiny" aria-label={`Remove ${w.target} ${KINDS[w.kind]}`} onClick={() => save(widgets.filter((x) => x.id !== w.id))}>
                    Remove
                  </button>
                </>
              )}
            </div>
            <Body w={w} cluster={cluster.id} secs={secs} snap={snap} />
          </section>
        ))}
      </div>

      {!widgets.length && !edit && (
        <section className="card blank">
          <h2>This dashboard is empty</h2>
          <p>Add a chart for any topic or consumer group.</p>
          <button type="button" className="btn pri" onClick={() => setEdit(true)}>Add the first widget</button>
        </section>
      )}
    </>
  )
}

function Body({ w, cluster, secs, snap }: { w: Widget; cluster: string; secs: number; snap: PageProps['snap'] }) {
  if (w.kind === 'traffic') return <Chart cluster={cluster} secs={secs} height={170} lines={[{ name: 'Produced', metric: `topic.rate_in:${w.target}`, color: 'var(--acc)' }]} />
  if (w.kind === 'published') return <CountChart cluster={cluster} secs={secs} height={170} metric={`topic.count:${w.target}`} now={written(snap, w.target)} />
  const g = snap.groups.find((x) => x.name === w.target)
  if (!g) return <p className="mute">This group is not on the cluster.</p>
  const behind = lagStatus(g) === 'behind'
  if (w.kind === 'lag') return <Chart cluster={cluster} secs={secs} height={170} lines={[{ name: 'Waiting', metric: `group.lag:${w.target}`, color: behind ? 'var(--del)' : 'var(--acc)' }]} />
  if (w.kind === 'read') return <CountChart cluster={cluster} secs={secs} height={170} metric={`group.count:${w.target}`} now={consumed(snap, g)} />
  if (w.kind === 'flow') {
    const read = { name: 'Read', metric: `group.rate_out:${w.target}`, color: 'var(--acc)' }
    const topic = mainTopic(g)?.topic
    return <Chart cluster={cluster} secs={secs} height={170} lines={topic ? [{ name: 'Produced', metric: `topic.rate_in:${topic}`, color: 'var(--acc)' }, read] : [read]} />
  }
  if (w.kind === 'parts')
    return (
      <div style={{ paddingTop: 10, display: 'flex', flexDirection: 'column', gap: 10 }}>
        <PartitionBars partitions={mainTopic(g)?.partitions ?? []} behind={behind} height={172} />
      </div>
    )
  return (
    <div className="single">
      <div className="num" style={{ color: behind ? 'var(--del)' : undefined }}>{k1(g.lag)}</div>
      <div className="mute" style={{ fontSize: 15 }}>messages waiting</div>
    </div>
  )
}
