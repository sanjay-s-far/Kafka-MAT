import { usePoll } from '../api'
import { Head } from '../parts'

type Row = { label: string; key: string; value: string; isDefault: boolean }

export default function Settings() {
  const settings = usePoll<{ groups: { title: string; rows: Row[] }[] }>('/settings', 0)
  return (
    <>
      <Head
        title="Settings"
        sub={
          <>
            Read only. To change a value, set its environment variable or edit <span className="mono">configuration.json</span>, then restart. Passwords and tokens are shown as ***.
          </>
        }
      />
      {settings.error && <div className="banner">{settings.error}</div>}
      {settings.data?.groups.map((g) => (
        <section className="card clip" aria-label={g.title} key={g.title}>
          <div className="card-head"><h2>{g.title}</h2></div>
          <div className="scroll">
            <table className="t" style={{ minWidth: 680 }}>
              <thead>
                <tr>
                  <th scope="col" style={{ width: '26%' }}>Setting</th>
                  <th scope="col" style={{ width: '34%' }}>Set with</th>
                  <th scope="col" style={{ width: '26%' }}>Value</th>
                  <th scope="col" style={{ width: '14%' }}>Source</th>
                </tr>
              </thead>
              <tbody>
                {g.rows.map((r) => (
                  <tr key={r.label}>
                    <th scope="row" style={{ fontWeight: 500 }}>{r.label}</th>
                    <td className="mono mute">{r.key}</td>
                    <td title={r.value} style={{ fontWeight: 500, color: /^(Not set|None|Disabled)$/.test(r.value) ? 'var(--mute)' : undefined }}>{r.value}</td>
                    <td className="mute">{r.isDefault ? 'Default' : 'Set'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      ))}
    </>
  )
}
