import { type FormEvent, useCallback, useEffect, useRef, useState } from 'react'

import {
  ApprovalStatus,
  type Approvals,
  type Decision,
  canApprove,
} from './ApprovalStatus'
import { StatusTable } from './StatusTable'

type Invitation = {
  id: string
  account: string
  grants_invitations: boolean
  state: 'pending' | 'issued' | 'enrolled' | 'revoked'
  expires_at_ms: number | null
  requester: Decision
  approval: Approvals
}

const endpoint = '/api/auth/invitations'
const button =
  'rounded-md border border-line bg-panel-heading px-3 py-2 text-sm font-medium hover:border-muted disabled:opacity-45'
const input =
  'w-full rounded-md border border-line bg-canvas px-3 py-2 text-ink'

export function Invitations({ account }: { account: string }) {
  const [invitations, setInvitations] = useState<Invitation[]>()
  const [target, setTarget] = useState('')
  const [grant, setGrant] = useState(false)
  const [issued, setIssued] = useState<{ id: string; code: string }>()
  const [sending, setSending] = useState(false)
  const [offline, setOffline] = useState(false)
  const [message, setMessage] = useState('')
  const revision = useRef(0)

  const refresh = useCallback(async () => {
    const current = ++revision.current
    try {
      const response = await fetch(endpoint, {
        cache: 'no-store',
        signal: AbortSignal.timeout(4_000),
      })
      if (response.status === 401 || response.status === 403) {
        if (current === revision.current) {
          setInvitations(undefined)
          setIssued(undefined)
        }
        return
      }
      if (!response.ok) throw new Error()
      const rows: Invitation[] = await response.json()
      if (current === revision.current) {
        setInvitations(rows)
        setOffline(false)
      }
    } catch {
      if (current === revision.current) setOffline(true)
    }
  }, [])

  useEffect(() => {
    let timer: number
    let stopped = false
    async function poll() {
      await refresh()
      if (!stopped) timer = window.setTimeout(poll, 3_000)
    }
    void poll()
    return () => {
      stopped = true
      window.clearTimeout(timer)
      revision.current++
    }
  }, [refresh])

  async function submit(
    path: string,
    onSuccess: (response: Response) => void | Promise<void>,
    body?: unknown,
  ) {
    setSending(true)
    setMessage('')
    try {
      const response = await fetch(endpoint + path, {
        method: 'POST',
        headers:
          body === undefined ? {} : { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(4_000),
      })
      if (response.ok) {
        await onSuccess(response)
      } else {
        const error = await response.json().catch(() => null)
        setMessage(
          error?.error ?? `Invitation API returned HTTP ${response.status}.`,
        )
      }
      await refresh()
    } catch {
      setMessage(
        'The invitation change could not be confirmed. Check its status and retry.',
      )
    } finally {
      setSending(false)
    }
  }

  function request(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    void submit(
      '',
      () => {
        setTarget('')
        setGrant(false)
      },
      { account: target.trim(), grants_invitations: grant },
    )
  }

  if (!invitations) return null
  const disabled = sending || offline
  return (
    <section
      aria-labelledby="invitations-title"
      className="mx-auto grid max-w-312 gap-4 px-[clamp(1rem,4.5vw,3.75rem)] pb-12"
    >
      <h2 id="invitations-title" className="text-lg font-bold">
        Account invitations
      </h2>
      <form className="flex flex-wrap items-end gap-4" onSubmit={request}>
        <label className="grid gap-1 text-sm text-muted">
          New account ID
          <input
            className={input}
            value={target}
            onChange={event => setTarget(event.target.value)}
            disabled={disabled}
            required
            maxLength={256}
            autoComplete="off"
            spellCheck={false}
          />
        </label>
        <label className="flex items-center gap-2 py-2 text-sm">
          <input
            type="checkbox"
            checked={grant}
            onChange={event => setGrant(event.target.checked)}
            disabled={disabled}
          />
          Can manage invitations
        </label>
        <button className={button} disabled={disabled}>
          Request invitation
        </button>
      </form>
      {offline && (
        <p role="status" className="text-warning">
          Invitation status is disconnected.
        </p>
      )}
      {message && (
        <p role="alert" className="text-warning">
          {message}
        </p>
      )}
      {invitations.length > 0 && (
        <StatusTable
          headingId="invitations-title"
          columns={['Account', 'Requested by', 'Status', 'Actions']}
        >
          {invitations.map(invitation => {
            const { id, requester, approval, state } = invitation
            const ready = approval.decisions.length >= approval.required
            const mayIssue =
              requester.operator === account &&
              ready &&
              (state === 'pending' || state === 'issued')
            const action = `/${encodeURIComponent(id)}`
            const expires = invitation.expires_at_ms
            return (
              <tr key={id}>
                <th scope="row">
                  {invitation.account}
                  {invitation.grants_invitations && (
                    <p className="text-sm text-muted">
                      Invitation administrator
                    </p>
                  )}
                </th>
                <td>
                  {requester.operator}
                  <p className="text-sm text-muted">
                    {new Date(requester.at_ms).toLocaleString()}
                  </p>
                </td>
                <td>
                  {state === 'pending'
                    ? ready
                      ? 'Ready to issue'
                      : 'Awaiting approval'
                    : state === 'issued' && expires
                      ? expires <= Date.now()
                        ? 'Expired'
                        : `Expires ${new Date(expires).toLocaleString()}`
                      : state === 'enrolled'
                        ? 'Enrolled'
                        : 'Revoked'}
                  <ApprovalStatus approval={approval} label="Approvals" />
                </td>
                <td>
                  {state === 'pending' &&
                    canApprove(approval, requester.operator, account) && (
                      <button
                        className={button}
                        disabled={disabled}
                        onClick={() =>
                          void submit(action + '/approve', () => {}, {
                            approve: true,
                          })
                        }
                      >
                        Approve invitation
                      </button>
                    )}
                  {mayIssue && (
                    <div className="grid gap-2">
                      <button
                        className={button}
                        disabled={disabled}
                        onClick={() =>
                          void submit(action + '/issue', async response => {
                            const { code } = await response.json()
                            setIssued({ id, code })
                          })
                        }
                      >
                        {state === 'issued'
                          ? 'Replace invitation code'
                          : 'Issue invitation code'}
                      </button>
                      {issued?.id === id && (
                        <label className="grid gap-1 text-sm text-muted">
                          Share this code privately
                          <input
                            className={`${input} font-mono`}
                            readOnly
                            value={issued.code}
                          />
                        </label>
                      )}
                    </div>
                  )}
                </td>
              </tr>
            )
          })}
        </StatusTable>
      )}
    </section>
  )
}
