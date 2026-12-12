import { type FormEvent, useCallback, useEffect, useRef, useState } from 'react'

import { formatCount } from '../utils/format'
import {
  ApprovalStatus,
  type Approvals,
  type Decision,
  canApprove,
} from './ApprovalStatus'
import { Badge } from './Badge'
import {
  CommandReconciliation,
  type CommandReviewJob,
} from './CommandReconciliation'

const phases = {
  awaiting_launch_approval: 'Awaiting launch approval',
  queued: 'Queued',
  pausing_ingress: 'Pausing venue ingress',
  capturing: 'Capturing snapshot',
  replaying: 'Replaying committed WAL',
  rebuilding_projection: 'Rebuilding projection',
  reconciling: 'Reconciling against venue records',
  starting_isolated: 'Starting isolated cluster',
  checking_commands: 'Checking venue records',
  reviewing_commands: 'Reconciliation needs review',
  awaiting_approval: 'Awaiting ingress approval',
  approved: 'Ready to reopen ingress',
  reopening_ingress: 'Reopening ingress',
  complete: 'Complete',
  mismatch: 'Reconciliation mismatch',
  failed: 'Failed',
  ingress_uncertain: 'Ingress state uncertain',
}
const terminal = new Set<Phase>(['complete', 'mismatch', 'failed'])
type Phase = keyof typeof phases
const planLabels = {
  restore_cluster: 'Restore cluster',
  rebuild_projection: 'Rebuild projection',
  pause_and_reconcile: 'Pause and reconcile',
}
type PlanKind = keyof typeof planLabels
type Comparison = {
  matched: number
  missing: number
  unexpected: number
  changed: number
}
type Job = CommandReviewJob & {
  id: string
  plan: string
  kind: PlanKind
  phase: Phase
  requested: Decision
  launch_approval: Approvals
  ingress_approval: Approvals | null
  wal_sequence: string | null
  reconciliation: {
    expected_wal_sequence: string
    restored_wal_sequence: string
    open_orders: Comparison
    gateway_watermarks: Comparison
  } | null
  problem: string | null
  updated_at_ms: number
}
type View = {
  can_launch: boolean
  can_approve: boolean
  operator: string | null
  available: boolean
  plans: { name: string; kind: PlanKind }[]
  jobs: Job[]
}
type Request = { id: string; plan: string }

const button =
  'rounded-md border border-line bg-panel-heading px-3 py-1.5 text-sm font-medium hover:border-muted disabled:opacity-45'

export function Recovery() {
  const [view, setView] = useState<View>()
  const [offline, setOffline] = useState(false)
  const [plan, setPlan] = useState('')
  const [pending, setPending] = useState<Request>()
  const [sending, setSending] = useState(false)
  const [message, setMessage] = useState('')
  const revision = useRef(0)
  const refresh = useCallback(async () => {
    const current = ++revision.current
    try {
      const response = await fetch('/api/recovery', {
        cache: 'no-store',
        signal: AbortSignal.timeout(4_000),
      })
      if (response.status === 403 || response.status === 404) {
        if (current === revision.current) setView(undefined)
        return
      }
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const result: View = await response.json()
      if (current === revision.current) {
        setView(result)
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
      if (!stopped) timer = window.setTimeout(poll, 2_000)
    }
    void poll()
    return () => {
      stopped = true
      window.clearTimeout(timer)
      revision.current++
    }
  }, [refresh])

  async function submit(path: string, body: unknown, request?: Request) {
    setSending(true)
    setMessage('')
    try {
      const response = await fetch(path, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          ...(request && { 'Idempotency-Key': request.id }),
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(4_000),
      })
      if (!response.ok) {
        const body = await response.json().catch(() => null)
        setMessage(
          body?.error ?? `Recovery API returned HTTP ${response.status}.`,
        )
      }
      if (request && response.status < 500) setPending(undefined)
      await refresh()
    } catch {
      setMessage(
        request
          ? 'The launch could not be confirmed. Retry with the same request ID.'
          : 'The approval could not be confirmed. Check the job status.',
      )
    } finally {
      setSending(false)
    }
  }

  function launch(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const request = pending ?? { id: crypto.randomUUID(), plan }
    setPending(request)
    void submit('/api/recovery/jobs', { plan: request.plan }, request)
  }

  if (!view) return null
  const disabled = offline || sending || !view.available
  const activeJobs = view.jobs.filter(job => !terminal.has(job.phase))
  const active = new Set(activeJobs.map(job => job.plan))
  const ingressBusy = activeJobs.some(job => job.kind !== 'rebuild_projection')
  const selectedKind = view.plans.find(option => option.name === plan)?.kind
  const unavailable = (name: string, kind: PlanKind | undefined) =>
    active.has(name) || (kind !== 'rebuild_projection' && ingressBusy)
  return (
    <section className="mt-8 space-y-4" aria-labelledby="recovery-title">
      <h2 id="recovery-title" className="text-lg font-bold">
        Recovery
      </h2>
      {offline && (
        <p role="status" className="text-warning">
          Recovery status is disconnected.
        </p>
      )}
      {!view.available && (
        <p role="status" className="text-warning">
          Recovery job storage is unavailable.
        </p>
      )}
      {view.can_launch && (
        <form onSubmit={launch} className="flex flex-wrap items-end gap-3">
          <label className="grid gap-1 text-sm text-muted">
            Recovery plan
            <select
              className="rounded-md border border-line bg-panel px-3 py-1.5 text-ink"
              value={plan}
              onChange={event => setPlan(event.target.value)}
              disabled={disabled || !!pending}
              required
            >
              <option value="">Select a plan</option>
              {view.plans.map(({ name, kind }) => (
                <option
                  key={name}
                  value={name}
                  disabled={unavailable(name, kind)}
                >
                  {name} · {planLabels[kind]}
                </option>
              ))}
            </select>
          </label>
          <button
            className={button}
            disabled={
              disabled ||
              (!pending && (!plan || unavailable(plan, selectedKind)))
            }
          >
            {pending
              ? 'Retry launch'
              : selectedKind === 'pause_and_reconcile'
                ? 'Pause and reconcile'
                : 'Launch recovery'}
          </button>
          {selectedKind === 'pause_and_reconcile' && (
            <p className="basis-full text-sm text-muted">
              This plan closes customer order entry through the venue adapter
              before capturing the surviving cluster. Check the job for
              reconciliation results and ingress approval.
            </p>
          )}
        </form>
      )}
      {message && (
        <p role="status" className="text-sm text-warning">
          {message}
        </p>
      )}
      {view.jobs.length === 0 && (
        <p className="text-sm text-muted">No recovery jobs yet.</p>
      )}
      <ul className="space-y-3">
        {view.jobs.map(job => (
          <li
            key={job.id}
            className="space-y-3 rounded-md border border-line bg-panel p-4"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h3 className="font-medium">{job.plan}</h3>
                <p className="font-mono text-xs wrap-anywhere text-muted">
                  {job.id}
                </p>
              </div>
              <Badge
                label={phases[job.phase]}
                tone={
                  job.phase === 'complete'
                    ? 'good'
                    : [
                          'failed',
                          'mismatch',
                          'ingress_uncertain',
                          'awaiting_launch_approval',
                          'awaiting_approval',
                          'reviewing_commands',
                        ].includes(job.phase)
                      ? 'warn'
                      : 'muted'
                }
              />
            </div>
            <div className="space-y-1 text-sm text-muted">
              <p>
                Requested by {job.requested.operator} ·{' '}
                {new Date(job.requested.at_ms).toLocaleString()}
              </p>
              <ApprovalStatus
                approval={job.launch_approval}
                label="Launch approvals"
              />
              {job.ingress_approval && (
                <ApprovalStatus
                  approval={job.ingress_approval}
                  label="Ingress approvals"
                />
              )}
              {job.wal_sequence !== null && (
                <p>Replayed through WAL {formatCount(job.wal_sequence)}</p>
              )}
              {job.reconciliation && (
                <dl className="grid gap-1">
                  <div>
                    <dt className="inline font-medium text-ink">
                      {job.command_review
                        ? 'Initial recovery point'
                        : 'Recovery point'}
                    </dt>{' '}
                    <dd className="inline">
                      expected WAL{' '}
                      {formatCount(job.reconciliation.expected_wal_sequence)} ·{' '}
                      {job.kind === 'pause_and_reconcile'
                        ? 'engine WAL'
                        : 'restored WAL'}{' '}
                      {formatCount(job.reconciliation.restored_wal_sequence)}
                    </dd>
                  </div>
                  <ResultRow
                    label="Open orders"
                    counts={job.reconciliation.open_orders}
                  />
                  <ResultRow
                    label="Gateway watermarks"
                    counts={job.reconciliation.gateway_watermarks}
                  />
                </dl>
              )}
            </div>
            {job.reconciliation && (
              <div className="flex flex-wrap gap-x-4 gap-y-1 text-sm">
                <a
                  className="underline"
                  href={`/api/recovery/jobs/${encodeURIComponent(job.id)}/reports/expected.tsv`}
                >
                  Download venue report
                </a>
                <a
                  className="underline"
                  href={`/api/recovery/jobs/${encodeURIComponent(job.id)}/reports/actual.tsv`}
                >
                  Download engine report
                </a>
              </div>
            )}
            {job.phase === 'mismatch' && (
              <p className="text-sm text-warning">
                Keep ingress closed. Compare the reports, reconcile the venue
                records, and launch the plan again.
              </p>
            )}
            {job.phase === 'awaiting_approval' && (
              <p className="text-sm text-muted">
                Verify the venue’s receipts, executions, and feed cursors before
                approving the reopening.
              </p>
            )}
            {job.problem && (
              <p className="text-sm text-warning">{job.problem}</p>
            )}
            <CommandReconciliation
              job={job}
              canAct={view.can_launch}
              disabled={disabled}
              button={button}
              refresh={refresh}
            />
            {view.can_approve &&
              job.phase === 'awaiting_launch_approval' &&
              canApprove(
                job.launch_approval,
                job.requested.operator,
                view.operator,
              ) && (
                <button
                  className={button}
                  disabled={disabled}
                  onClick={() =>
                    void submit(
                      `/api/recovery/jobs/${encodeURIComponent(job.id)}/approve-launch`,
                      { approve: true },
                    )
                  }
                >
                  Approve launch for {job.plan}
                </button>
              )}
            {view.can_approve &&
              job.phase === 'awaiting_approval' &&
              job.ingress_approval &&
              canApprove(
                job.ingress_approval,
                job.requested.operator,
                view.operator,
              ) && (
                <button
                  className={button}
                  disabled={disabled}
                  onClick={() => {
                    void submit(
                      `/api/recovery/jobs/${encodeURIComponent(job.id)}/approve`,
                      { reopen_ingress: true },
                    )
                  }}
                >
                  Approve reopening ingress for {job.plan}
                </button>
              )}
          </li>
        ))}
      </ul>
    </section>
  )
}

function ResultRow({ label, counts }: { label: string; counts: Comparison }) {
  return (
    <div>
      <dt className="inline font-medium text-ink">{label}</dt>{' '}
      <dd className="inline">
        {counts.matched} matched · {counts.changed} changed · {counts.missing}{' '}
        missing · {counts.unexpected} unexpected
      </dd>
    </div>
  )
}
