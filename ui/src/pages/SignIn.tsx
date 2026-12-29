import { useState, type FormEvent } from 'react'
import { api } from '../api'
import { Mark } from '../parts'

export default function SignIn({ done }: { done: () => void }) {
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)

  const submit = async (e: FormEvent) => {
    e.preventDefault()
    setBusy(true)
    setError('')
    try {
      await api('/login', { method: 'POST', body: { username, password } })
      done()
    } catch (err) {
      setError((err as Error).message)
      setPassword('')
      setBusy(false)
    }
  }

  return (
    <main className="signin">
      <form className="card" onSubmit={submit}>
        <div className="brand">
          <Mark />
          <div>
            <div>Kafka MAT</div>
            <small>Monitoring and Alerting Tool</small>
          </div>
        </div>
        <h1>Sign in</h1>
        <label>
          Username
          <input className="field" name="username" autoComplete="username" autoFocus required value={username} onChange={(e) => setUsername(e.target.value)} />
        </label>
        <label>
          Password
          <input className="field" type="password" name="password" autoComplete="current-password" required value={password} onChange={(e) => setPassword(e.target.value)} />
        </label>
        {error && <p className="error" role="alert">{error}</p>}
        <button type="submit" className="btn pri" disabled={busy}>
          {busy ? 'Signing in' : 'Sign in'}
        </button>
      </form>
    </main>
  )
}
