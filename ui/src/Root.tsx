import { useEffect, useState } from 'react'
import { api, SIGNED_OUT } from './api'
import App from './App'
import SignIn from './pages/SignIn'

type Session = { loginEnabled: boolean; signedIn: boolean; username: string | null }

/** Shows the sign-in page first when the server asks for one. */
export default function Root() {
  const [session, setSession] = useState<Session>()
  const [error, setError] = useState('')

  const check = () =>
    api<Session>('/session').then(
      (s) => {
        setSession(s)
        setError('')
      },
      (e) => setError(e.message),
    )

  useEffect(() => {
    // The app sets this itself once it is shown; the sign-in page needs it too.
    try {
      document.documentElement.classList.toggle('dark', localStorage.getItem('kmat.colors') === 'dark')
    } catch {
      // Storage is blocked: stay with the light theme.
    }
    check()
    addEventListener(SIGNED_OUT, check)
    return () => removeEventListener(SIGNED_OUT, check)
  }, [])

  if (!session)
    return (
      <div className="blank">
        <h2>{error ? 'Cannot reach the Kafka MAT server' : 'Connecting'}</h2>
        <p>{error}</p>
      </div>
    )
  if (!session.signedIn) return <SignIn done={check} />
  return <App user={session.username} signOut={() => api('/logout', { method: 'POST' }).finally(check)} />
}
