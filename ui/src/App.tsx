import { useEffect, useRef, useState } from 'react'
import { go, href, setPaused, usePoll, type AlertData, type Cluster, type Meta, type Rule, type Snapshot } from './api'
import { useBoards, type Boards } from './boards'
import { brokerHealth, markStale, plural } from './data'
import { Mark, Plus } from './parts'
import { Select } from './Select'
import type { useTheme } from './theme'
import AlertSheet, { blankRule } from './AlertSheet'
import Alerts from './pages/Alerts'
import Clusters from './pages/Clusters'
import Dashboards from './pages/Dashboards'
import { Groups, GroupDetail } from './pages/Groups'
import Overview from './pages/Overview'
import Schemas from './pages/Schemas'
import Settings from './pages/Settings'
import { Topics, TopicDetail } from './pages/Topics'
import { Consumer, Publisher, UTILITIES } from './pages/Utility'

export type PageProps = {
  meta: Meta
  cluster: Cluster
  snap: Snapshot
  alerts?: AlertData
  secs: number
  setSecs: (s: number) => void
  /** Opens the alert panel, on an existing rule or with some fields filled in. */
  editAlert: (start?: Partial<Rule>) => void
  reloadAlerts: () => void
}

const NAV: [string, string, string][] = [
  ['', 'Overview', 'M4 4h7v7H4zM13 4h7v4h-7zM13 11h7v9h-7zM4 14h7v6H4z'],
  ['topics', 'Topics', 'M4 6h16M4 12h16M4 18h10'],
  ['groups', 'Consumer groups', 'M9 11a3.5 3.5 0 1 0 0-7 3.5 3.5 0 0 0 0 7zM2.5 20c0-4 3-6 6.5-6s6.5 2 6.5 6M16 4.5a3.5 3.5 0 0 1 0 6.5M18.5 14.5c2 .8 3 2.8 3 5.5'],
  ['alerts', 'Alerts', 'M6 16V11a6 6 0 0 1 12 0v5l1.5 2h-15zM10 21h4'],
  ['dashboards', 'Dashboards', 'M4 4h16v16H4zM4 10h16M10 10v10'],
  ['schemas', 'Schemas', 'M8 4c-3 0-3 2-3 4s0 3-2 4c2 1 2 2 2 4s0 4 3 4M16 4c3 0 3 2 3 4s0 3 2 4c-2 1-2 2-2 4s0 4-3 4'],
  ['utility', 'Utility', 'M4 8h15M15 4l4 4-4 4M20 16H5M9 12l-4 4 4 4'],
  ['clusters', 'Clusters', 'M12 3l8 4.5v9L12 21l-8-4.5v-9zM4 7.5l8 4.5 8-4.5M12 12v9'],
  ['settings', 'Settings', 'M4 8h9M19 8h1M4 16h1M11 16h9M16 11a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM8 19a3 3 0 1 0 0-6 3 3 0 0 0 0 6z'],
]

const Icon = ({ d, size = 18 }: { d: string; size?: number }) => (
  <svg width={size} height={size} viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round">
    <path d={d} />
  </svg>
)

const route = () => location.hash.replace(/^#\/?/, '').split('/').map(decodeURIComponent)

const stored = (key: string) => {
  try {
    return localStorage.getItem(key)
  } catch {
    return null
  }
}

export default function App({ theme, user, signOut }: { theme: ReturnType<typeof useTheme>; user: string | null; signOut: () => void }) {
  const [[page = '', item], setRoute] = useState(route)
  const [clusterId, setClusterId] = useState(() => stored('kmat.cluster'))
  const [live, setLive] = useState(true)
  const [secs, setSecs] = useState(3600)
  const [sheet, setSheet] = useState<Rule | null>(null)
  const [editBoard, setEditBoard] = useState(false)

  useEffect(() => {
    const onHash = () => {
      setRoute(route())
      window.scrollTo(0, 0)
    }
    addEventListener('hashchange', onHash)
    return () => removeEventListener('hashchange', onHash)
  }, [])

  const meta = usePoll<Meta>('/meta')
  const cluster = meta.data?.clusters.find((c) => c.id === clusterId) ?? meta.data?.clusters[0]
  const snap = usePoll<Snapshot>(cluster ? `/clusters/${encodeURIComponent(cluster.id)}/snapshot` : null)
  const alerts = usePoll<AlertData>('/alerts')
  const boards = useBoards(meta.data, cluster?.id, snap.data)

  if (!meta.data || !cluster)
    return (
      <div className="blank">
        <h2>{meta.error ? 'Cannot reach the Kafka MAT server' : 'Connecting'}</h2>
        <p>{meta.error}</p>
      </div>
    )

  const flexi = meta.data.mode === 'flexi'
  const editAlert = (start?: Partial<Rule>) => setSheet({ ...blankRule(cluster.id, snap.data), ...start })
  const mine = alerts.data && { ...alerts.data, rules: alerts.data.rules.filter((r) => r.rule.cluster === cluster.id), events: alerts.data.events.filter((e) => e.cluster === cluster.id) }
  const problem = snap.error ?? cluster.error
  // While the cluster cannot be reached, the last figures stay on screen but no status is claimed for them.
  const shown = snap.data && (problem ? markStale(snap.data) : snap.data)
  const props: PageProps | undefined = shown && { meta: meta.data, cluster, snap: shown, alerts: mine, secs, setSecs, editAlert, reloadAlerts: alerts.reload }
  const counts: Record<string, number | undefined> = {
    topics: snap.data?.topics.filter((t) => !t.internal).length,
    groups: snap.data?.groups.length,
    alerts: mine?.rules.length || undefined,
  }
  const themeLabel = theme.dark ? 'Switch to light theme' : 'Switch to dark theme'
  const board = item ?? boards.boards[0]?.id
  const utility = item ?? UTILITIES[0][0]

  return (
    <div className="app">
      <header className="top">
        <a className="brand" href={href('')}>
          <Mark />
          <div>
            <div>Kafka MAT</div>
            <small>Monitoring and Alerting Tool</small>
          </div>
        </a>
        <Search snap={snap.data} />
        <div className="spring" />
        <button
          type="button"
          className="live quiet"
          aria-pressed={!live}
          title={live ? 'Pause the screen' : 'Resume updates'}
          onClick={() => {
            setPaused(live)
            setLive(!live)
          }}
        >
          <span className="dot" style={{ background: problem ? 'var(--del)' : live ? 'var(--ok)' : 'var(--mute)' }} />
          {problem ? 'Not updating' : live ? `Updates every ${meta.data.refreshSecs} s` : 'Paused'}
        </button>
        <button type="button" className="new" onClick={() => editAlert()} disabled={!flexi || !snap.data} title={flexi ? undefined : 'Alerts need Flexi mode'}>
          <Plus />
          New alert
        </button>
        <button type="button" className="round quiet" aria-label={themeLabel} title={themeLabel} onClick={theme.toggle}>
          <svg width="18" height="18" viewBox="0 0 18 18" aria-hidden="true">
            <circle cx="9" cy="9" r="7" fill="none" stroke="currentColor" strokeWidth="1.6" />
            <path d="M9 2a7 7 0 0 1 0 14z" fill="currentColor" />
          </svg>
        </button>
        {user && (
          <button type="button" className="btn" title={`Signed in as ${user}`} onClick={signOut}>
            Sign out
          </button>
        )}
      </header>

      <div className="body">
        <nav className="side" aria-label="Main">
          <div className="cluster">
            <span>Cluster</span>
            <Select
              label="Cluster"
              value={cluster.id}
              options={meta.data.clusters.map((c) => ({ value: c.id, label: c.name }))}
              onChange={(id) => {
                setClusterId(id)
                localStorage.setItem('kmat.cluster', id)
                go(page, ...(page === 'utility' && item ? [item] : []))
              }}
            />
          </div>
          <div className="nav">
            {NAV.map(([key, label, d]) => (
              <div key={key}>
                <a className="row" href={href(key)} aria-current={page === key ? 'page' : undefined}>
                  <Icon d={d} />
                  <span className="grow">{label}</span>
                  <span className="count num">{counts[key]}</span>
                </a>
                {key === 'dashboards' && page === 'dashboards' && <BoardMenu boards={boards} active={board} onNew={() => setEditBoard(true)} onPick={() => setEditBoard(false)} />}
                {key === 'utility' && page === 'utility' && (
                  <div className="subnav">
                    {UTILITIES.map(([id, name, d]) => (
                      <a key={id} className="row" href={href('utility', id)} aria-current={utility === id ? 'true' : undefined}>
                        <Icon d={d} size={16} />
                        {name}
                      </a>
                    ))}
                  </div>
                )}
              </div>
            ))}
          </div>
          {shown && (
            <div className="brokers">
              <h2>Brokers</h2>
              {shown.brokers.map((b) => {
                const { behind } = brokerHealth(shown, b.id)
                return (
                  <div key={b.id} title={`${b.host}:${b.port}`}>
                    <span className="mono">broker-{b.id}</span>
                    {shown.stale || behind ? (
                      <b style={{ color: 'var(--del)', fontWeight: 500 }}>{shown.stale ? 'Unknown' : `${plural(behind, 'replica')} behind`}</b>
                    ) : (
                      <span className="mute">{shown.controller === b.id ? 'Controller' : 'In sync'}</span>
                    )}
                  </div>
                )
              })}
            </div>
          )}
        </nav>

        <main className="main">
          {problem && <div className="banner">{problem}</div>}
          {page === 'clusters' ? (
            <Clusters meta={meta.data} />
          ) : page === 'settings' ? (
            <Settings />
          ) : !props ? (
            <div className="blank">
              <h2>Collecting the first snapshot</h2>
              <p>This takes a few seconds after the server starts.</p>
            </div>
          ) : page === 'topics' ? (
            item ? <TopicDetail key={cluster.id + item} {...props} name={item} /> : <Topics {...props} />
          ) : page === 'groups' ? (
            item ? <GroupDetail key={cluster.id + item} {...props} name={item} /> : <Groups {...props} />
          ) : page === 'dashboards' ? (
            <Dashboards {...props} boards={boards} id={board} edit={editBoard} setEdit={setEditBoard} />
          ) : page === 'alerts' ? (
            <Alerts {...props} />
          ) : page === 'schemas' ? (
            <Schemas key={cluster.id} {...props} />
          ) : page === 'utility' ? (
            utility === 'consumer' ? <Consumer key={cluster.id} {...props} /> : <Publisher key={cluster.id} {...props} />
          ) : (
            <Overview key={cluster.id} {...props} />
          )}
        </main>
      </div>

      {sheet && shown && (
        <AlertSheet
          start={sheet}
          snap={shown}
          close={() => setSheet(null)}
          saved={() => {
            setSheet(null)
            alerts.reload()
          }}
        />
      )}
    </div>
  )
}

function Search({ snap }: { snap?: Snapshot }) {
  const [q, setQ] = useState('')
  const input = useRef<HTMLInputElement>(null)
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key === 'k') {
        e.preventDefault()
        input.current?.focus()
      }
    }
    addEventListener('keydown', onKey)
    return () => removeEventListener('keydown', onKey)
  }, [])

  const want = q.trim().toLowerCase()
  const found = want && snap
    ? [
        ...snap.topics.map((t) => ({ name: t.name, kind: 'Topic', page: 'topics' })),
        ...snap.groups.map((g) => ({ name: g.name, kind: 'Group', page: 'groups' })),
      ].filter((x) => x.name.toLowerCase().includes(want)).slice(0, 10)
    : []
  const pick = (x: (typeof found)[number]) => {
    setQ('')
    go(x.page, x.name)
  }

  return (
    <div className="search">
      <input
        ref={input}
        aria-label="Find a topic or group"
        placeholder="Find a topic or group"
        value={q}
        onChange={(e) => setQ(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === 'Escape') setQ('')
          if (e.key === 'Enter' && found[0]) pick(found[0])
        }}
      />
      {want && (
        <div className="results">
          {found.map((x) => (
            <button type="button" key={x.kind + x.name} className="row" onClick={() => pick(x)}>
              <span className="mono grow ellipsis">{x.name}</span>
              <span className="mute small">{x.kind}</span>
            </button>
          ))}
          {!found.length && <p className="mute">No topic or group has that name.</p>}
        </div>
      )}
    </div>
  )
}

function BoardMenu({ boards, active, onNew, onPick }: { boards: Boards; active?: string; onNew: () => void; onPick: () => void }) {
  if (!boards.ready) return null
  return (
    <div className="subnav">
      {boards.boards.map((b) => (
        <a key={b.id} className="row" href={href('dashboards', b.id)} onClick={onPick} aria-current={active === b.id ? 'true' : undefined}>
          <span className="ellipsis">{b.name || 'Untitled'}</span>
        </a>
      ))}
      <button
        type="button"
        className="row"
        onClick={() => {
          onNew()
          go('dashboards', boards.create())
        }}
      >
        + New dashboard
      </button>
    </div>
  )
}
