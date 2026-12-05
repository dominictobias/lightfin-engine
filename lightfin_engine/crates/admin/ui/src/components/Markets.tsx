import { type FormEvent, useCallback, useEffect, useState } from 'react'

import { Badge } from './Badge'
import { StatusTable } from './StatusTable'

type ClearingMode = 'spot' | 'venue_cleared'
type MarketStatus = 'active' | 'paused' | 'retired'
type Definition = {
  market_id: number
  symbol: string
  clearing: ClearingMode
  base_asset_id: number
  base_asset: string
  quote_asset_id: number
  quote_asset: string
  tick_size: string
  lot_size: string
  min_order_size: string
  max_order_quantity: string
  min_price: string
  max_price: string
  max_orders: number
  max_price_levels: number
}
type Market = Definition & { status: MarketStatus }
type Action =
  | { action: 'list'; definition: Definition }
  | { action: 'pause' | 'resume' | 'retire'; market_id: number }
type Receipt = {
  submission: {
    request_id: string
    operator: string
    submitted_at_ms: number
    gateway_sequence: string
    action: Action
  }
  committed:
    | null
    | ({ wal_sequence: string } & (
        | { outcome: 'applied'; status: MarketStatus }
        | { outcome: 'rejected'; reason: string }
      ))
}
type MarketView = {
  catalog: null | { wal_sequence: string; markets: Market[] }
  catalog_configured: boolean
  catalog_stale: boolean
  can_manage: boolean
  recent_actions: Receipt[]
  pending_problem: string | null
}
type Submission = { id: string; action: Action }

const operations = {
  list: 'List',
  pause: 'Pause',
  resume: 'Resume',
  retire: 'Retire',
}
const rejections: Record<string, string> = {
  DuplicateMarket: 'Market ID or symbol already reserved',
  InvalidMarketDefinition: 'Invalid market definition',
  InvalidMarketTransition: 'Market status no longer permits this action',
  MarketHasOpenOrders: 'Cancel all resting orders before retiring',
  UnknownMarket: 'Market ID is unknown',
}
const button =
  'rounded-md border border-line bg-panel-heading px-3 py-1.5 text-sm font-medium hover:border-muted disabled:opacity-45'

const fields = [
  { label: 'Market ID', name: 'market_id', kind: 'integer', max: 65_535 },
  { label: 'Symbol', name: 'symbol', kind: 'text', max: 24 },
  {
    label: 'Base asset ID',
    name: 'base_asset_id',
    spot: true,
    kind: 'integer',
  },
  {
    label: 'Base asset',
    name: 'base_asset',
    spot: true,
    kind: 'text',
    max: 16,
  },
  {
    label: 'Quote asset ID',
    name: 'quote_asset_id',
    spot: true,
    kind: 'integer',
  },
  {
    label: 'Quote asset',
    name: 'quote_asset',
    spot: true,
    kind: 'text',
    max: 16,
  },
  { label: 'Tick size', name: 'tick_size', kind: 'decimal' },
  { label: 'Lot size', name: 'lot_size', kind: 'decimal' },
  { label: 'Minimum order size', name: 'min_order_size', kind: 'decimal' },
  {
    label: 'Maximum order quantity',
    name: 'max_order_quantity',
    kind: 'decimal',
    initial: '0',
  },
  { label: 'Minimum price', name: 'min_price', kind: 'decimal', initial: '0' },
  { label: 'Maximum price', name: 'max_price', kind: 'decimal', initial: '0' },
  { label: 'Order slots', name: 'max_orders', kind: 'integer', max: 1_000_000 },
  {
    label: 'Price levels',
    name: 'max_price_levels',
    kind: 'integer',
    max: 100_000,
  },
] as const

function listing(form: HTMLFormElement): Definition {
  const data = new FormData(form)
  const values = fields.map(field => {
    const value = String(data.get(field.name) ?? '').trim()
    if (field.kind === 'integer') return [field.name, Number(value)]
    if (field.kind === 'text') return [field.name, value]
    if (!/^\d+(\.\d{1,8})?$/.test(value))
      throw new Error(
        `${field.label} needs a decimal with up to eight fractional digits.`,
      )
    const [whole, fraction = ''] = value.split('.')
    const units = BigInt(whole + fraction.padEnd(8, '0'))
    if (units > (1n << 64n) - 1n)
      throw new Error(`${field.label} exceeds the supported range.`)
    return [field.name, units.toString()]
  })
  return {
    ...Object.fromEntries(values),
    clearing: data.get('clearing'),
  } as Definition
}

function decimal(units: string) {
  const digits = units.padStart(9, '0')
  const fraction = digits.slice(-8).replace(/0+$/, '')
  return fraction ? `${digits.slice(0, -8)}.${fraction}` : digits.slice(0, -8)
}

export function Markets() {
  const [view, setView] = useState<MarketView>()
  const [offline, setOffline] = useState(false)
  const [submission, setSubmission] = useState<Submission>()
  const [sending, setSending] = useState(false)
  const [message, setMessage] = useState('')
  const [clearing, setClearing] = useState<ClearingMode>('spot')
  const refresh = useCallback(async () => {
    try {
      const response = await fetch('/api/markets', {
        cache: 'no-store',
        signal: AbortSignal.timeout(4_000),
      })
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      setView(await response.json())
      setOffline(false)
    } catch {
      setOffline(true)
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
    }
  }, [refresh])

  const pending = view?.recent_actions.some(
    receipt => receipt.committed === null,
  )
  const disabled = offline || Boolean(pending || submission || sending)

  async function submit(request: Submission) {
    setSubmission(request)
    setSending(true)
    setMessage('')
    try {
      const response = await fetch('/api/markets/actions', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Idempotency-Key': request.id,
        },
        body: JSON.stringify(request.action),
        signal: AbortSignal.timeout(4_000),
      })
      if (response.ok) {
        await refresh()
        setSubmission(undefined)
      } else {
        const body = await response.json().catch(() => null)
        setMessage(
          body?.error ?? `Operator API returned HTTP ${response.status}.`,
        )
        if (response.status < 500) setSubmission(undefined)
      }
    } catch {
      setMessage(
        'The submission could not be confirmed. Retry with the same request ID.',
      )
    } finally {
      setSending(false)
    }
  }

  function start(action: Action) {
    if (disabled) return
    void submit({ id: crypto.randomUUID(), action })
  }

  function list(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    try {
      start({ action: 'list', definition: listing(event.currentTarget) })
    } catch (error) {
      setMessage(
        error instanceof Error ? error.message : 'Invalid market definition.',
      )
    }
  }

  if (!view || (!view.catalog_configured && !view.can_manage)) return null
  const stale = offline || view.catalog_stale
  return (
    <section className="mt-8 space-y-4" aria-labelledby="markets-title">
      <header>
        <h2 id="markets-title" className="text-lg font-bold">
          Markets
        </h2>
        {view.catalog ? (
          <p className="text-sm text-muted">
            Catalog at WAL {view.catalog.wal_sequence}
            {stale ? ' · Stale' : ''}
          </p>
        ) : view.catalog_configured ? (
          <p className="text-sm text-muted">
            Waiting for a committed market catalog.
          </p>
        ) : null}
      </header>
      {view.can_manage && (
        <p className="text-sm text-muted">
          Pause a market and cancel all resting orders before retiring it.
          Retirement permanently reserves the market ID and symbol.
        </p>
      )}
      {view.catalog && (
        <StatusTable
          headingId="markets-title"
          columns={[
            'Market',
            'Clearing',
            'Status',
            'Definition',
            ...(view.can_manage ? ['Actions'] : []),
          ]}
        >
          {view.catalog.markets.map(market => (
            <tr key={market.market_id}>
              <th scope="row">
                {market.symbol}{' '}
                <span className="text-muted">#{market.market_id}</span>
              </th>
              <td>
                {market.clearing === 'venue_cleared'
                  ? 'Venue-cleared'
                  : `Spot · ${market.base_asset} / ${market.quote_asset}`}
              </td>
              <td>
                <Badge
                  label={market.status}
                  tone={
                    market.status === 'active'
                      ? 'good'
                      : market.status === 'paused'
                        ? 'warn'
                        : 'muted'
                  }
                />
              </td>
              <td>
                <details>
                  <summary className="cursor-pointer text-sm text-muted">
                    View parameters
                  </summary>
                  <dl className="mt-2 grid gap-1 text-sm">
                    {fields
                      .slice(2)
                      .filter(
                        field =>
                          field.kind !== 'text' &&
                          (market.clearing !== 'venue_cleared' ||
                            !('spot' in field)),
                      )
                      .map(field => (
                        <div
                          key={field.name}
                          className="flex justify-between gap-3"
                        >
                          <dt className="text-muted">{field.label}</dt>
                          <dd>
                            {field.kind === 'decimal'
                              ? decimal(market[field.name])
                              : market[field.name]}
                          </dd>
                        </div>
                      ))}
                  </dl>
                </details>
              </td>
              {view.can_manage && (
                <td>
                  <div className="flex gap-2">
                    {market.status === 'active' && (
                      <button
                        className={button}
                        disabled={disabled || stale}
                        onClick={() =>
                          start({
                            action: 'pause',
                            market_id: market.market_id,
                          })
                        }
                      >
                        Pause
                      </button>
                    )}
                    {market.status === 'paused' && (
                      <>
                        <button
                          className={button}
                          disabled={disabled || stale}
                          onClick={() =>
                            start({
                              action: 'resume',
                              market_id: market.market_id,
                            })
                          }
                        >
                          Resume
                        </button>
                        <button
                          className={button}
                          disabled={disabled || stale}
                          onClick={() => {
                            if (
                              window.confirm(
                                `Retire ${market.symbol} permanently? Its book must be empty.`,
                              )
                            )
                              start({
                                action: 'retire',
                                market_id: market.market_id,
                              })
                          }}
                        >
                          Retire
                        </button>
                      </>
                    )}
                  </div>
                </td>
              )}
            </tr>
          ))}
        </StatusTable>
      )}
      {view.can_manage && (
        <>
          <details className="rounded-md border border-line bg-panel p-4">
            <summary className="cursor-pointer font-semibold">
              List a market
            </summary>
            <p className="my-3 text-sm text-muted">
              Use up to eight decimal places. Zero leaves a risk limit
              unbounded.
            </p>
            <form
              className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4"
              onSubmit={list}
            >
              <label className="grid gap-1 text-sm text-muted">
                Clearing
                <select
                  name="clearing"
                  value={clearing}
                  onChange={event =>
                    setClearing(event.target.value as ClearingMode)
                  }
                  className="w-full rounded-md border border-line bg-canvas px-2.5 py-1.5 text-ink"
                >
                  <option value="spot">Spot</option>
                  <option value="venue_cleared">Venue-cleared</option>
                </select>
              </label>
              {fields
                .filter(field => clearing === 'spot' || !('spot' in field))
                .map(field => (
                  <label
                    key={field.name}
                    className="grid gap-1 text-sm text-muted"
                  >
                    {field.label}
                    <input
                      required
                      type={field.kind === 'integer' ? 'number' : 'text'}
                      inputMode={
                        field.kind === 'decimal' ? 'decimal' : undefined
                      }
                      name={field.name}
                      min={field.kind === 'integer' ? 0 : undefined}
                      max={
                        field.kind === 'integer'
                          ? 'max' in field
                            ? field.max
                            : 4_294_967_295
                          : undefined
                      }
                      maxLength={field.kind === 'text' ? field.max : undefined}
                      defaultValue={
                        'initial' in field ? field.initial : undefined
                      }
                      className="w-full rounded-md border border-line bg-canvas px-2.5 py-1.5 text-ink"
                    />
                  </label>
                ))}
              <button
                type="submit"
                className={button + ' self-end'}
                disabled={disabled}
              >
                List market
              </button>
            </form>
          </details>
          {message && (
            <p role="alert" className="text-sm text-warning">
              {message}
            </p>
          )}
          {submission && !sending && (
            <button className={button} onClick={() => void submit(submission)}>
              Retry submission
            </button>
          )}
          {view.pending_problem && (
            <p role="status" className="text-sm text-warning">
              {view.pending_problem}
            </p>
          )}
          {view.recent_actions.length > 0 && (
            <section
              aria-labelledby="market-actions-title"
              className="space-y-3"
            >
              <h3 id="market-actions-title" className="font-semibold">
                Recent market actions
              </h3>
              <StatusTable
                headingId="market-actions-title"
                columns={[
                  'Action',
                  'Operator',
                  'Submitted',
                  'Outcome',
                  'Committed WAL',
                ]}
              >
                {view.recent_actions.map(({ submission, committed }) => {
                  const action = submission.action
                  const market =
                    action.action === 'list'
                      ? action.definition.market_id
                      : action.market_id
                  return (
                    <tr key={submission.request_id}>
                      <th scope="row">
                        {operations[action.action]} #{market}
                      </th>
                      <td>{submission.operator}</td>
                      <td>
                        {new Date(submission.submitted_at_ms).toLocaleString()}
                      </td>
                      <td
                        className={
                          committed?.outcome === 'rejected'
                            ? 'text-warning'
                            : ''
                        }
                      >
                        {committed === null
                          ? 'Pending commit'
                          : committed.outcome === 'applied'
                            ? `Committed · ${committed.status}`
                            : `Rejected · ${rejections[committed.reason] ?? committed.reason}`}
                      </td>
                      <td className="font-mono">
                        {committed?.wal_sequence ?? '—'}
                      </td>
                    </tr>
                  )
                })}
              </StatusTable>
            </section>
          )}
        </>
      )}
    </section>
  )
}
