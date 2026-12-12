import { expect, test } from '@playwright/test'

import type { Approvals } from '../src/components/ApprovalStatus'

const timestamp = 1_800_000_000_000
const definition = {
  market_id: 42,
  symbol: 'BTC-EUR',
  tick_size: '1000000',
  lot_size: '10000',
  min_order_size: '100000',
  max_order_quantity: '0',
  min_price: '0',
  max_price: '0',
  max_orders: 10_000,
  max_price_levels: 1_000,
}
type MarketStatus = 'active' | 'paused' | 'retired'
type Receipt = {
  submission: {
    request_id: string
    operator: string
    submitted_at_ms: number
    gateway_sequence: string
    action: unknown
    approval: Approvals
  }
  committed:
    | null
    | ({ wal_sequence: string } & (
        | { outcome: 'applied'; status: MarketStatus }
        | { outcome: 'rejected'; reason: string }
      ))
}

test.beforeEach(async ({ context }) => {
  await context.route('/api/**', route => route.abort('blockedbyclient'))
  await context.route('/api/auth', route =>
    route.fulfill({
      json: { enabled: false, account: null, setup_required: false },
    }),
  )
  await context.route('/api/status', route => route.fulfill({ status: 503 }))
  await context.route('/api/markets', route =>
    route.fulfill({
      json: {
        catalog: null,
        catalog_configured: false,
        catalog_stale: false,
        can_manage: false,
        operator: null,
        recent_actions: [],
        pending_problem: null,
      },
    }),
  )
  await context.route('/api/recovery', route => route.fulfill({ status: 403 }))
})

test('lists, pauses, resumes, and retires a market after commit', async ({
  page,
}) => {
  let status: MarketStatus | undefined
  let wal = 100
  const receipts: Receipt[] = []
  await page.route('/api/markets', route =>
    route.fulfill({
      json: {
        catalog: {
          wal_sequence: String(wal),
          reported_at_ms: timestamp,
          markets: status ? [{ ...definition, status }] : [],
        },
        catalog_configured: true,
        catalog_stale: false,
        can_manage: true,
        operator: 'market-operator',
        recent_actions: receipts,
        pending_problem: null,
      },
    }),
  )
  await page.route('/api/markets/actions', async route => {
    const receipt: Receipt = {
      submission: {
        request_id: route.request().headers()['idempotency-key'],
        operator: 'market-operator',
        submitted_at_ms: timestamp,
        gateway_sequence: String(receipts.length + 1),
        action: route.request().postDataJSON(),
        approval: { required: 0, decisions: [] },
      },
      committed: null,
    }
    receipts.unshift(receipt)
    await route.fulfill({ status: 202, json: receipt })
  })

  await page.goto('/')
  const markets = page.getByRole('region', { name: 'Markets', exact: true })
  const row = markets.getByRole('row', { name: /BTC-EUR #42/ })
  const audit = markets.getByRole('table', { name: 'Recent market actions' })
  const list = markets.getByRole('button', { name: 'List market' })
  await markets.getByText('List a market', { exact: true }).click()
  for (const [label, value] of Object.entries({
    'Market ID': '42',
    Symbol: 'BTC-EUR',
    'Tick size': '0.01',
    'Lot size': '0.0001',
    'Minimum order size': '0.001',
    'Order slots': '10000',
    'Price levels': '1000',
  })) {
    await markets.getByLabel(label, { exact: true }).fill(value)
  }

  const lifecycle: { label: string; next: MarketStatus; rejected?: true }[] = [
    { label: 'List', next: 'active' },
    { label: 'Pause', next: 'paused' },
    { label: 'Resume', next: 'active' },
    { label: 'Pause', next: 'paused' },
    { label: 'Retire', next: 'paused', rejected: true },
    { label: 'Retire', next: 'retired' },
  ]

  for (const { label, next, rejected } of lifecycle) {
    await test.step(`${label} BTC-EUR`, async () => {
      const button =
        label === 'List' ? list : row.getByRole('button', { name: label })
      const body =
        label === 'List'
          ? { action: 'list', definition }
          : { action: label.toLowerCase(), market_id: 42 }
      if (label === 'Retire') page.once('dialog', dialog => dialog.accept())
      const [request] = await Promise.all([
        page.waitForRequest('/api/markets/actions'),
        button.click(),
      ])
      expect(request.method()).toBe('POST')
      expect(request.postDataJSON()).toEqual(body)
      expect(request.headers()['idempotency-key']).toMatch(/^[\da-f-]{36}$/i)

      const pending = audit
        .getByRole('row')
        .filter({ hasText: 'Pending commit' })
      await expect(pending.getByRole('rowheader')).toHaveText(`${label} #42`)
      await expect(list).toBeDisabled()
      if (status)
        await expect(row.getByText(status, { exact: true })).toBeVisible()
      else await expect(row).toHaveCount(0)

      status = next
      const sequence = String(++wal)
      receipts[0].committed = rejected
        ? {
            outcome: 'rejected',
            reason: 'MarketHasOpenOrders',
            wal_sequence: sequence,
          }
        : { outcome: 'applied', status, wal_sequence: sequence }
      const committed = audit.getByRole('row').filter({
        has: page.getByRole('cell', { name: sequence, exact: true }),
      })
      await expect(committed).toContainText(
        rejected
          ? 'Rejected · Cancel all resting orders before retiring'
          : `Committed · ${status}`,
      )
      await expect(row.getByText(status, { exact: true })).toBeVisible()
    })
  }
  expect(
    new Set(receipts.map(receipt => receipt.submission.request_id)).size,
  ).toBe(lifecycle.length)
  await expect(
    row.getByRole('button', { name: /^(Pause|Resume|Retire)$/ }),
  ).toHaveCount(0)
})

test('shows market approval progress and hides voting from the requester and prior approvers', async ({
  page,
  context,
}) => {
  const receipt: Receipt = {
    submission: {
      request_id: 'list-42',
      operator: 'requester',
      submitted_at_ms: timestamp,
      gateway_sequence: '1',
      action: { action: 'list', definition },
      approval: { required: 2, decisions: [] },
    },
    committed: null,
  }
  await context.route('/api/markets', route =>
    route.fulfill({
      json: {
        catalog: null,
        catalog_configured: false,
        catalog_stale: false,
        can_manage: true,
        operator: new URL(route.request().frame().url()).searchParams.get(
          'operator',
        ),
        recent_actions: [receipt],
        pending_problem: null,
      },
    }),
  )
  const path = '/api/markets/actions/list-42/approve'
  await context.route(path, async route => {
    const operator = new URL(route.request().frame().url()).searchParams.get(
      'operator',
    )!
    receipt.submission.approval.decisions.push({ operator, at_ms: timestamp })
    await route.fulfill({ status: 202, json: receipt })
  })

  await page.goto('/?operator=requester')
  const requester = page.getByRole('row', { name: /List #42/ })
  await expect(requester).toContainText('Awaiting approval')
  await expect(requester.getByRole('button')).toHaveCount(0)

  for (const [index, name] of ['alice', 'bob'].entries()) {
    const approver = await context.newPage()
    await approver.goto(`/?operator=${name}`)
    const row = approver.getByRole('row', { name: /List #42/ })
    await expect(row).toContainText('BTC-EUR')
    await row.getByText('View parameters').click()
    await expect(row.getByText('Tick size')).toBeVisible()
    const approve = row.getByRole('button', { name: 'Approve list #42' })
    const [request] = await Promise.all([
      approver.waitForRequest(path),
      approve.click(),
    ])
    expect(request.method()).toBe('POST')
    expect(request.postDataJSON()).toEqual({ approve: true })
    await expect(row).toContainText(`Approvals · ${index + 1} of 2`)
    await expect(row).toContainText(`Approved by ${name}`)
    await expect(approve).toHaveCount(0)
    await expect(row).toContainText(
      index === 0 ? 'Awaiting approval' : 'Pending commit',
    )
  }
})

test('shows the market catalog with read-only operator permissions', async ({
  page,
}) => {
  await page.route('/api/markets', route =>
    route.fulfill({
      json: {
        catalog: {
          wal_sequence: '100',
          reported_at_ms: timestamp,
          markets: [{ ...definition, status: 'active' }],
        },
        catalog_configured: true,
        catalog_stale: false,
        can_manage: false,
        operator: null,
        recent_actions: [],
        pending_problem: null,
      },
    }),
  )
  const denied = page.waitForResponse('/api/recovery')
  await page.goto('/')
  expect((await denied).status()).toBe(403)
  const markets = page.getByRole('region', { name: 'Markets', exact: true })
  await expect(markets.getByRole('row', { name: /BTC-EUR #42/ })).toContainText(
    'active',
  )
  await expect(markets.getByText('List a market', { exact: true })).toHaveCount(
    0,
  )
  await expect(markets.getByRole('button', { name: 'Pause' })).toHaveCount(0)
  await expect(
    page.getByRole('region', { name: 'Recovery', exact: true }),
  ).toHaveCount(0)
})

test('retries a recovery launch and follows approval through completion', async ({
  page,
  context,
}) => {
  const plan = 'cluster-restore'
  const counts = { matched: 3, missing: 0, unexpected: 0, changed: 0 }
  const job = {
    id: '',
    plan,
    kind: 'restore_cluster',
    phase: 'awaiting_launch_approval',
    requested: { operator: 'recovery-requester', at_ms: timestamp },
    launch_approval: { required: 1, decisions: [] } as Approvals,
    ingress_approval: { required: 1, decisions: [] } as Approvals,
    wal_sequence: null as string | null,
    reconciliation: null as {
      expected_wal_sequence: string
      restored_wal_sequence: string
      open_orders: typeof counts
      gateway_watermarks: typeof counts
    } | null,
    problem: null,
    updated_at_ms: timestamp,
  }
  const view = () => ({
    available: true,
    plans: [{ name: plan, kind: 'restore_cluster' }],
    jobs: job.id ? [job] : [],
  })
  await page.route('/api/recovery', route =>
    route.fulfill({
      json: {
        ...view(),
        can_launch: true,
        can_approve: true,
        operator: 'recovery-requester',
      },
    }),
  )
  let launchAttempts = 0
  await page.route('/api/recovery/jobs', async route => {
    if (++launchAttempts === 1) {
      await route.fulfill({
        status: 503,
        json: { error: 'Recovery job storage is unavailable' },
      })
    } else {
      job.id = route.request().headers()['idempotency-key']
      await route.fulfill({ status: 202, json: job })
    }
  })
  await page.goto('/')
  const recovery = page.getByRole('region', { name: 'Recovery', exact: true })
  const select = recovery.getByLabel('Recovery plan')
  const launch = recovery.getByRole('button', { name: 'Launch recovery' })
  await expect(launch).toBeDisabled()
  await select.selectOption(plan)
  const [first] = await Promise.all([
    page.waitForRequest('/api/recovery/jobs'),
    launch.click(),
  ])
  expect(first.method()).toBe('POST')
  expect(first.postDataJSON()).toEqual({ plan })
  const jobId = first.headers()['idempotency-key']
  expect(jobId).toMatch(/^[\da-f-]{36}$/i)
  await expect(recovery.getByRole('status')).toHaveText(
    'Recovery job storage is unavailable',
  )
  await expect(select).toBeDisabled()
  const [retry] = await Promise.all([
    page.waitForRequest('/api/recovery/jobs'),
    recovery.getByRole('button', { name: 'Retry launch' }).click(),
  ])
  expect(retry.method()).toBe('POST')
  expect(retry.postDataJSON()).toEqual({ plan })
  expect(retry.headers()['idempotency-key']).toBe(jobId)
  await expect(
    recovery.getByText('Awaiting launch approval', { exact: true }),
  ).toBeVisible()
  await expect(launch).toBeDisabled()
  const launchApprovalName = `Approve launch for ${plan}`
  await expect(
    recovery.getByRole('button', { name: launchApprovalName }),
  ).toHaveCount(0)

  const approver = await context.newPage()
  await approver.route('/api/recovery', route =>
    route.fulfill({
      json: {
        ...view(),
        can_launch: false,
        can_approve: true,
        operator: 'ingress-approver',
      },
    }),
  )
  const launchApprovalPath = `/api/recovery/jobs/${jobId}/approve-launch`
  await approver.route(launchApprovalPath, async route => {
    job.phase = 'queued'
    job.launch_approval.decisions.push({
      operator: 'ingress-approver',
      at_ms: timestamp,
    })
    await route.fulfill({ status: 202, json: job })
  })
  await approver.goto('/')
  const [launchApproval] = await Promise.all([
    approver.waitForRequest(launchApprovalPath),
    approver.getByRole('button', { name: launchApprovalName }).click(),
  ])
  expect(launchApproval.method()).toBe('POST')
  expect(launchApproval.postDataJSON()).toEqual({ approve: true })
  await expect(approver.getByText('Queued', { exact: true })).toBeVisible()

  job.phase = 'awaiting_approval'
  job.wal_sequence = '842'
  job.reconciliation = {
    expected_wal_sequence: '842',
    restored_wal_sequence: '842',
    open_orders: counts,
    gateway_watermarks: counts,
  }
  const approvalName = `Approve reopening ingress for ${plan}`
  await expect(
    recovery.getByText('Awaiting ingress approval', { exact: true }),
  ).toBeVisible()
  await expect(
    recovery.getByText('expected WAL 842 · restored WAL 842'),
  ).toBeVisible()
  await expect(
    recovery.getByRole('button', { name: approvalName }),
  ).toHaveCount(0)

  const approvalPath = `/api/recovery/jobs/${jobId}/approve`
  await approver.route(approvalPath, async route => {
    job.phase = 'reopening_ingress'
    job.ingress_approval.decisions.push({
      operator: 'ingress-approver',
      at_ms: timestamp,
    })
    await route.fulfill({ status: 202, json: job })
  })
  const approval = approver.getByRole('button', { name: approvalName })
  await expect(approval).toBeEnabled()
  await expect(
    approver.getByRole('button', { name: 'Launch recovery' }),
  ).toHaveCount(0)
  const [request] = await Promise.all([
    approver.waitForRequest(approvalPath),
    approval.click(),
  ])
  expect(request.method()).toBe('POST')
  expect(request.postDataJSON()).toEqual({ reopen_ingress: true })
  await expect(
    approver.getByText('Reopening ingress', { exact: true }),
  ).toBeVisible()
  await expect(approval).toHaveCount(0)
  job.phase = 'complete'
  await expect(recovery.getByText('Complete', { exact: true })).toBeVisible()
  await expect(recovery.getByText('Ingress approvals · 1 of 1')).toBeVisible()
  await expect(launch).toBeEnabled()
})

test('offers surviving cluster reconciliation and keeps a mismatch visible', async ({
  page,
}) => {
  const plan = 'venue-a-reconcile'
  const counts = { matched: 3, missing: 0, unexpected: 0, changed: 0 }
  const job = {
    id: '',
    plan,
    kind: 'pause_and_reconcile',
    phase: 'pausing_ingress',
    requested: { operator: 'recovery-requester', at_ms: timestamp },
    launch_approval: { required: 0, decisions: [] },
    ingress_approval: { required: 1, decisions: [] },
    wal_sequence: '842',
    reconciliation: {
      expected_wal_sequence: '842',
      restored_wal_sequence: '842',
      open_orders: { ...counts, changed: 1 },
      gateway_watermarks: counts,
    },
    problem: null,
    updated_at_ms: timestamp,
  }
  await page.route('/api/recovery', route =>
    route.fulfill({
      json: {
        available: true,
        plans: [{ name: plan, kind: job.kind }],
        jobs: job.id ? [job] : [],
        can_launch: true,
        can_approve: true,
        operator: 'recovery-requester',
      },
    }),
  )
  await page.route('/api/recovery/jobs', async route => {
    job.id = route.request().headers()['idempotency-key']
    await route.fulfill({ status: 202, json: job })
  })
  await page.goto('/')
  const recovery = page.getByRole('region', { name: 'Recovery', exact: true })
  await recovery.getByLabel('Recovery plan').selectOption(plan)
  await recovery.getByRole('button', { name: 'Pause and reconcile' }).click()
  await expect(recovery.getByText('Pausing venue ingress')).toBeVisible()
  job.phase = 'mismatch'
  await expect(recovery.getByText('Reconciliation mismatch')).toBeVisible()
  await expect(recovery.getByText(/Keep ingress closed/)).toBeVisible()
  await expect(
    recovery.getByRole('link', { name: 'Download venue report' }),
  ).toHaveAttribute('href', `/api/recovery/jobs/${job.id}/reports/expected.tsv`)
  await expect(
    recovery.getByRole('link', { name: 'Download engine report' }),
  ).toHaveAttribute('href', `/api/recovery/jobs/${job.id}/reports/actual.tsv`)
  await expect(
    recovery.getByRole('button', { name: /Approve reopening ingress/ }),
  ).toHaveCount(0)
})

test('resubmits only the next gateway command from the recovery queue', async ({
  page,
}) => {
  const mismatch = (sequence: string) => ({
    id: `order-${sequence}`,
    summary: `Missing order ${sequence}`,
    venue: 'Committed',
    engine: 'Absent',
    command: { gateway_id: 2, sequence, next_expected_sequence: '4' },
  })
  let confirmed = false
  await page.route('/api/recovery', route =>
    route.fulfill({
      json: {
        can_launch: true,
        can_approve: false,
        available: true,
        operator: 'operator',
        plans: [],
        jobs: [
          {
            id: 'command-review',
            plan: 'venue-recovery',
            kind: 'pause_and_reconcile',
            phase: confirmed ? 'awaiting_approval' : 'reviewing_commands',
            requested: { operator: 'operator', at_ms: timestamp },
            launch_approval: { required: 0, decisions: [] },
            ingress_approval: { required: 1, decisions: [] },
            wal_sequence: '842',
            reconciliation: null,
            problem: null,
            updated_at_ms: timestamp,
            command_review: {
              revision: confirmed ? 'action-confirmed' : 'initial',
              verified: confirmed,
              mismatches: confirmed ? [] : ['4', '5'].map(mismatch),
            },
            review_action: confirmed
              ? {
                  id: 'confirmed',
                  complete: true,
                  result: { status: 'committed', receipt: 'Order accepted' },
                }
              : null,
          },
        ],
      },
    }),
  )
  const path = '/api/recovery/jobs/command-review/reconcile'
  await page.route(path, route => {
    confirmed = true
    return route.fulfill({ status: 202, json: {} })
  })

  await page.goto('/')
  const queue = page.getByRole('region', { name: 'Recovery', exact: true })
  await expect(queue.getByText('Missing order 5')).toBeVisible()
  const resubmit = queue.getByRole('button', { name: 'Resubmit', exact: true })
  await expect(resubmit).toHaveCount(1)
  await resubmit.click()
  const [request] = await Promise.all([
    page.waitForRequest(path),
    queue.getByRole('button', { name: 'Confirm resubmission' }).click(),
  ])
  expect(request.headers()['idempotency-key']).toBeTruthy()
  expect(request.postDataJSON()).toEqual({
    action: 'resubmit',
    revision: 'initial',
    mismatch_id: 'order-4',
  })
  await expect(
    queue.getByText('Resubmission receipt · Order accepted'),
  ).toBeVisible()
  await expect(queue.getByText('Awaiting ingress approval')).toBeVisible()
})
