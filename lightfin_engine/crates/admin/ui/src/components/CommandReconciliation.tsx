import { useState } from 'react'

import { formatCount } from '../utils/format'

type Mismatch = {
  id: string
  summary: string
  venue: string
  engine: string
  command: {
    gateway_id: number
    sequence: string
    next_expected_sequence: string
  } | null
}

type Review = {
  revision: string
  verified: boolean
  mismatches: Mismatch[]
}

type ReviewAction = {
  id: string
  complete: boolean
  result:
    | { status: 'committed'; receipt: string }
    | { status: 'not_sent'; reason: string }
    | null
}

export type CommandReviewJob = {
  id: string
  phase: string
  command_review: Review | null
  review_action: ReviewAction | null
}

type Action =
  | { action: 'refresh'; revision: string | null }
  | { action: 'resubmit'; revision: string; mismatch_id: string }
  | { action: 'retry'; action_id: string }

export function CommandReconciliation({
  job,
  canAct,
  disabled,
  button,
  refresh,
}: {
  job: CommandReviewJob
  canAct: boolean
  disabled: boolean
  button: string
  refresh: () => Promise<void>
}) {
  const [selected, setSelected] = useState<{
    row: Mismatch
    revision: string
  }>()
  const [pending, setPending] = useState<{ id: string; body: Action }>()
  const [sending, setSending] = useState(false)
  const [message, setMessage] = useState('')
  const review = job.command_review
  const working = job.phase === 'checking_commands'
  const reviewing = job.phase === 'reviewing_commands'
  const maySubmit = canAct && reviewing
  const blocked = disabled || sending || !!pending
  const retry = job.review_action && !job.review_action.complete
  const confirmation =
    selected?.revision === review?.revision ? selected : undefined

  if (!review && !working && !reviewing && !pending) return null

  async function submit(body: Action) {
    const request = pending ?? { id: crypto.randomUUID(), body }
    setPending(request)
    setSelected(undefined)
    setSending(true)
    setMessage('')
    try {
      const response = await fetch(
        `/api/recovery/jobs/${encodeURIComponent(job.id)}/reconcile`,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Idempotency-Key': request.id,
          },
          body: JSON.stringify(request.body),
          signal: AbortSignal.timeout(4_000),
        },
      )
      if (!response.ok) {
        const error = await response.json().catch(() => null)
        setMessage(
          error?.error ?? `Recovery API returned HTTP ${response.status}.`,
        )
      }
      if (response.status < 500) setPending(undefined)
      await refresh()
    } catch {
      setMessage(
        'The request could not be confirmed. Retry with the same request ID.',
      )
      await refresh()
    } finally {
      setSending(false)
    }
  }

  return (
    <section className="space-y-3 border-t border-line pt-3">
      <h4 className="font-medium">Reconcile venue records</h4>
      {working && (
        <p role="status" className="text-sm text-muted">
          Checking the venue records and recovered history…
        </p>
      )}
      {review?.verified && review.mismatches.length === 0 && !working && (
        <p className="text-sm text-muted">
          The venue verified the recovered records.
        </p>
      )}
      {reviewing && review?.mismatches.length === 0 && (
        <p className="text-sm text-muted">
          Venue verification is still pending.
        </p>
      )}
      {!!review?.mismatches.length && (
        <ul className="space-y-2">
          {review.mismatches.map(row => (
            <li
              key={row.id}
              className="space-y-2 rounded-md border border-line p-3 text-sm"
            >
              <p className="font-medium wrap-anywhere">{row.summary}</p>
              <dl className="grid gap-2 sm:grid-cols-2">
                <div>
                  <dt className="text-muted">Venue record</dt>
                  <dd className="wrap-anywhere">{row.venue}</dd>
                </div>
                <div>
                  <dt className="text-muted">Recovered engine</dt>
                  <dd className="wrap-anywhere">{row.engine}</dd>
                </div>
              </dl>
              {row.command && (
                <p className="text-muted">
                  Gateway {row.command.gateway_id} · Sequence{' '}
                  {formatCount(row.command.sequence)} · Next expected{' '}
                  {formatCount(row.command.next_expected_sequence)}
                </p>
              )}
              {maySubmit &&
                !retry &&
                row.command &&
                row.command.sequence === row.command.next_expected_sequence && (
                  <button
                    className={button}
                    disabled={blocked}
                    onClick={() =>
                      setSelected({ row, revision: review.revision })
                    }
                  >
                    Resubmit
                  </button>
                )}
              {maySubmit && confirmation?.row.id === row.id && row.command && (
                <div className="flex flex-wrap items-center gap-2">
                  <p className="basis-full text-muted">
                    Resubmit the original command for gateway{' '}
                    {row.command.gateway_id}, sequence{' '}
                    {formatCount(row.command.sequence)}? Replaying it can
                    produce a different fill.
                  </p>
                  <button
                    className={button}
                    disabled={blocked}
                    onClick={() =>
                      void submit({
                        action: 'resubmit',
                        revision: confirmation.revision,
                        mismatch_id: row.id,
                      })
                    }
                  >
                    Confirm resubmission
                  </button>
                  <button
                    className={button}
                    onClick={() => setSelected(undefined)}
                  >
                    Cancel
                  </button>
                </div>
              )}
            </li>
          ))}
        </ul>
      )}
      {job.review_action?.result?.status === 'committed' && (
        <p className="text-sm wrap-anywhere">
          Resubmission receipt · {job.review_action.result.receipt}
        </p>
      )}
      {job.review_action?.result?.status === 'not_sent' && (
        <p className="text-sm wrap-anywhere">
          Command was not sent · {job.review_action.result.reason}
        </p>
      )}
      {message && (
        <p role="status" className="text-sm text-warning">
          {message}
        </p>
      )}
      {canAct && pending && (
        <button
          className={button}
          disabled={disabled || sending}
          onClick={() => void submit(pending.body)}
        >
          Retry request
        </button>
      )}
      {maySubmit && !pending && (
        <button
          className={button}
          disabled={blocked}
          onClick={() =>
            void submit(
              retry && job.review_action
                ? { action: 'retry', action_id: job.review_action.id }
                : { action: 'refresh', revision: review?.revision ?? null },
            )
          }
        >
          {retry ? 'Retry reconciliation action' : 'Recheck venue records'}
        </button>
      )}
    </section>
  )
}
