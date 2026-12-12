import { type FormEvent, useCallback, useEffect, useState } from 'react'

import { Invitations } from './components/Invitations'
import {
  type Purpose,
  finishSignIn,
  newCredentials,
  signOut,
  supportsKeyAuth,
} from './keyAuth'

type Session = {
  enabled: boolean
  account: string | null
  setup_required: boolean
}

const button =
  'rounded-md border border-line bg-panel-heading px-3 py-2 text-sm font-medium hover:border-muted disabled:opacity-45'
const input =
  'w-full rounded-md border border-line bg-canvas px-3 py-2 text-ink'
const labels = {
  sign_in: 'Sign in',
  enroll: 'Set up account',
  recover: 'Recover account',
} as const

export function AccountGate({ children }: { children: React.ReactNode }) {
  const [session, setSession] = useState<Session>()
  const [message, setMessage] = useState('')
  const refresh = useCallback(async () => {
    try {
      const response = await fetch('/api/auth', {
        cache: 'no-store',
        signal: AbortSignal.timeout(4_000),
      })
      if (!response.ok) throw new Error()
      setSession(await response.json())
      setMessage('')
    } catch {
      setMessage('Lightfin sign-in is unavailable. Try again.')
    }
  }, [])

  useEffect(() => {
    void refresh()
  }, [refresh])

  useEffect(() => {
    if (!session?.account) return
    const timer = window.setInterval(() => void refresh(), 30_000)
    return () => window.clearInterval(timer)
  }, [refresh, session?.account])

  if (session && !session.enabled) return children
  if (session?.account)
    return (
      <>
        <div className="mx-auto flex max-w-312 items-center justify-end gap-3 px-5 pt-4 text-sm">
          <span className="text-muted">{session.account}</span>
          <button
            className={button}
            onClick={async () => {
              try {
                await signOut()
                await refresh()
              } catch {
                setMessage('Could not sign out. Try again.')
              }
            }}
          >
            Sign out
          </button>
        </div>
        {message && (
          <p role="alert" className="text-center text-warning">
            {message}
          </p>
        )}
        {children}
        <Invitations account={session.account} />
      </>
    )
  return (
    <main className="mx-auto max-w-xl px-5 py-12">
      <h1 className="mb-6 text-3xl font-bold">Lightfin Admin</h1>
      {session ? (
        <SignIn
          key={String(session.setup_required)}
          setupRequired={session.setup_required}
          signedIn={refresh}
        />
      ) : message ? (
        <>
          <p role="alert" className="mb-3 text-warning">
            {message}
          </p>
          <button className={button} onClick={() => void refresh()}>
            Try again
          </button>
        </>
      ) : (
        <p role="status" className="text-muted">
          Checking sign-in status…
        </p>
      )}
    </main>
  )
}

function SignIn({
  signedIn,
  setupRequired,
}: {
  signedIn: () => Promise<void>
  setupRequired: boolean
}) {
  const [purpose, setPurpose] = useState<Purpose>(
    setupRequired ? 'setup' : 'sign_in',
  )
  const [account, setAccount] = useState('')
  const [credential, setCredential] = useState('')
  const [created, setCreated] = useState<ReturnType<typeof newCredentials>>()
  const [positions, setPositions] = useState<number[]>([])
  const [confirming, setConfirming] = useState(false)
  const [sending, setSending] = useState(false)
  const [message, setMessage] = useState('')
  const supported = supportsKeyAuth()
  const credentialLabel = {
    sign_in: 'Sign-in phrase',
    setup: 'One-time setup code',
    enroll: 'Invitation code',
    recover: 'Recovery code',
  }[purpose]

  function choose(next: Purpose) {
    setPurpose(next)
    setCredential('')
    setCreated(undefined)
    setConfirming(false)
    setMessage('')
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    setMessage('')
    if (!supported || sending) return
    if (purpose !== 'sign_in' && !created) {
      setCreated(newCredentials())
      const [first, offset] = crypto.getRandomValues(new Uint8Array(2))
      const position = first % 24
      setPositions(
        [position, (position + 1 + (offset % 23)) % 24].sort((a, b) => a - b),
      )
      return
    }
    if (created && !confirming) {
      setConfirming(true)
      return
    }
    if (created) {
      const form = new FormData(event.currentTarget)
      if (
        positions.some(
          position =>
            String(form.get(`word-${position}`) ?? '')
              .trim()
              .toLowerCase() !== created.words[position],
        )
      ) {
        setMessage(
          'Those words do not match. Check the saved phrase and try again.',
        )
        return
      }
    }
    setSending(true)
    try {
      await finishSignIn(purpose, account.trim(), credential.trim(), created)
      setCredential('')
      setCreated(undefined)
      setConfirming(false)
      await signedIn()
    } catch (error) {
      setMessage(error instanceof Error ? error.message : 'Could not sign in.')
    } finally {
      setSending(false)
    }
  }

  return (
    <section className="space-y-5 rounded-md border border-line bg-panel p-5">
      {purpose === 'setup' ? (
        <div>
          <h2 className="font-semibold">Create the first administrator</h2>
          <p className="mt-2 text-sm text-muted">
            On the admin server, read <code>setup-code</code> in the configured
            admin state directory. Choose the account ID you’ll use to sign in.
          </p>
        </div>
      ) : (
        <nav aria-label="Account" className="flex flex-wrap gap-2">
          {(Object.keys(labels) as (keyof typeof labels)[]).map(action => (
            <button
              key={action}
              type="button"
              aria-pressed={purpose === action}
              disabled={sending}
              onClick={() => choose(action)}
              className={`${button} aria-pressed:border-positive`}
            >
              {labels[action]}
            </button>
          ))}
        </nav>
      )}
      {setupRequired && !created && (
        <button
          type="button"
          className={button}
          disabled={sending}
          onClick={() => choose(purpose === 'setup' ? 'enroll' : 'setup')}
        >
          {purpose === 'setup'
            ? 'Use an invitation'
            : 'Set up first administrator'}
        </button>
      )}
      {!supported && (
        <p role="alert" className="text-warning">
          Key sign-in requires HTTPS and a browser with ML-DSA Web Crypto
          support.
        </p>
      )}
      <form className="grid gap-4" onSubmit={submit} autoComplete="off">
        {!created && (
          <>
            <label className="grid gap-1 text-sm text-muted">
              Account ID
              <input
                className={input}
                value={account}
                required
                maxLength={256}
                onChange={event => setAccount(event.target.value)}
                spellCheck={false}
                autoCapitalize="none"
              />
            </label>
            <label className="grid gap-1 text-sm text-muted">
              {credentialLabel}
              <input
                className={input}
                type="password"
                value={credential}
                required
                spellCheck={false}
                autoCapitalize="none"
                onChange={event => setCredential(event.target.value)}
              />
            </label>
          </>
        )}
        {created && !confirming && (
          <div className="grid gap-4">
            <div>
              <h2 className="font-semibold">Save your sign-in phrase</h2>
              <p className="my-2 text-sm text-muted">
                Save these 24 words in order in your password manager. You will
                use them to sign in.
              </p>
              <ol
                aria-label="Sign-in phrase"
                className="grid list-inside list-decimal grid-cols-2 gap-1 rounded-md bg-canvas p-3 font-mono text-sm sm:grid-cols-3"
              >
                {created.words.map((word, index) => (
                  <li key={index}>{word}</li>
                ))}
              </ol>
            </div>
            <div className="grid gap-2">
              <h2 className="font-semibold">Save your recovery codes</h2>
              {created.recovery.map((code, index) => (
                <label key={index} className="grid gap-1 text-sm text-muted">
                  Recovery code {index + 1}
                  <input
                    className={`${input} font-mono`}
                    readOnly
                    value={code}
                    aria-describedby="recovery-code-help"
                  />
                </label>
              ))}
            </div>
            <p id="recovery-code-help" className="text-sm text-muted">
              Save these separately from your sign-in phrase. Any one code can
              recover your account and replace the whole set.
            </p>
            <label className="flex items-center gap-2 text-sm">
              <input type="checkbox" required />I saved the sign-in phrase and
              recovery codes.
            </label>
          </div>
        )}
        {created && confirming && (
          <div className="grid gap-3">
            <h2 className="font-semibold">Check your saved phrase</h2>
            {positions.map(position => (
              <label key={position} className="grid gap-1 text-sm text-muted">
                Word {position + 1}
                <input
                  className={input}
                  name={`word-${position}`}
                  type="password"
                  required
                />
              </label>
            ))}
            <button
              type="button"
              className={`${button} justify-self-start`}
              onClick={() => setConfirming(false)}
            >
              Show phrase again
            </button>
          </div>
        )}
        {message && (
          <p role="alert" className="text-sm text-warning">
            {message}
          </p>
        )}
        {purpose === 'setup' && created && message && (
          <button
            type="button"
            className={`${button} justify-self-start`}
            onClick={() => {
              setCreated(undefined)
              setConfirming(false)
              setMessage('')
            }}
          >
            Back to account details
          </button>
        )}
        <button
          className={`${button} justify-self-start`}
          disabled={!supported || sending}
        >
          {sending
            ? 'Verifying…'
            : purpose === 'sign_in'
              ? 'Sign in'
              : !created
                ? 'Generate credentials'
                : confirming
                  ? 'Confirm and sign in'
                  : 'Check saved phrase'}
        </button>
      </form>
    </section>
  )
}
