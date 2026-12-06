export type Decision = { operator: string; at_ms: number }

export type Approvals = { required: number; decisions: Decision[] }

export function canApprove(
  approval: Approvals,
  requester: string,
  operator: string | null,
) {
  return (
    operator !== null &&
    operator !== requester &&
    approval.decisions.length < approval.required &&
    !approval.decisions.some(vote => vote.operator === operator)
  )
}

export function ApprovalStatus({
  approval,
  label,
}: {
  approval: Approvals
  label: string
}) {
  if (approval.required === 0) return null
  return (
    <div className="space-y-1 text-sm text-muted">
      <p>
        {label} · {approval.decisions.length} of {approval.required}
      </p>
      {approval.decisions.length > 0 && (
        <ul>
          {approval.decisions.map(vote => (
            <li key={vote.operator}>
              Approved by {vote.operator} ·{' '}
              {new Date(vote.at_ms).toLocaleString()}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}
