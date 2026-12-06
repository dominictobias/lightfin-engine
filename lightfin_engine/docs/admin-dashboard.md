# Admin dashboard

`lightfin-admin` runs one status collector and serves a React dashboard and a
JSON API from the same cache. Run it on operations
infrastructure with private UDP access to the voter command addresses. The
collector sends at most one unsequenced health request per voter each pass. It
waits five seconds between passes by default. The collector reads checkpoint,
projection, and optional market catalog reports from local files on the
operations host.

The dashboard shows a leader when a ready voter reports that it is serving
as leader and a majority of configured voters report the same leader in the
highest observed term.

## Build and run

From `lightfin_engine/`, build the UI with Node.js 24 and Bun, then build the
Rust binary.

```sh
bun install --cwd crates/admin/ui --frozen-lockfile
bun run --cwd crates/admin/ui build
cargo build --locked --release -p lightfin-admin
```

Create `admin.json` on the operations host. Include every Raft voter and use
the same IDs as the engine. Projection names identify each reported projection.

```json
{
  "voters": [
    {"id": 1, "command_address": "10.0.1.11:9000", "checkpoint_log": "/srv/lightfin-status/voter-1.json"},
    {"id": 2, "command_address": "10.0.1.12:9000", "checkpoint_log": "/srv/lightfin-status/voter-2.json"},
    {"id": 3, "command_address": "10.0.1.13:9000", "checkpoint_log": "/srv/lightfin-status/voter-3.json"}
  ],
  "projections": [
    {"name": "Venue A balances", "report_file": "/srv/lightfin-status/venue-a-balances.json"}
  ]
}
```

```sh
target/release/lightfin-admin --config admin.json --ui-dir crates/admin/ui/dist
```

Open `http://127.0.0.1:8080/`. For shared use, put the HTTP listener behind
the operations team's authenticated proxy. Keep report files outside the UI
directory. Status-only operation needs no command-plane gateway grant. Fetch the
same status for a CLI with `curl -fsS http://127.0.0.1:8080/api/status`.
WAL indexes, voter IDs, and Raft terms are decimal strings in the response
to preserve their full `u64` range in browsers.

## Run the browser tests

From `lightfin_engine/crates/admin/ui`, install dependencies and Chromium,
then run the Playwright suite.

```sh
bun install --frozen-lockfile
bunx playwright install chromium
bun run test:e2e
```

Playwright builds and serves the dashboard locally. The tests use simulated
operator API responses for market commits, recovery jobs, and permissions,
so they can run without a trading cluster or operations credentials.

## Feed the collector

Write each report as one JSON object and atomically replace the previous file
after the new object is complete. Keep the files scoped to the WAL history
configured for this dashboard. Use fresh report files when switching to an
isolated restoration or reseeding the cluster.

**Checkpoints.** Have the existing log pipeline retain the most recent
`committed checkpoint published` journal record for each voter, preserving
the origin timestamp. Keep info logging enabled for the `consensus` target
on the voters. The following command shows the record format on a voter, and
can be used on a forwarded journal on the operations host.

```sh
journalctl -u lightfin-node1.service --no-pager --output=json \
  --output-fields=MESSAGE --grep='committed checkpoint published' --lines=1
```

The collector accepts the `MESSAGE` and `__REALTIME_TIMESTAMP` fields from
that output. The engine emits this event after publishing a new checkpoint.
Until a matching record arrives, the dashboard shows the checkpoint as
unavailable. It displays the highest logged checkpoint sequence across the
voters and uses the publication timestamp for its age.

**Venue projections.** Have each venue report its durable, record-complete
projection cursor and the replay floor for the source it uses. The floor is
the lowest record-complete cursor the source can resume after. For Lightfin
checkpoint-backed replay this is the source's published snapshot WAL index.
Report the floor from the venue's normal recovery observations or telemetry.
If a floor is unavailable, omit it and the UI will show expiry as unknown.
Use the report's original Unix timestamp in milliseconds so the UI can
show when the venue last reported, even if the collector is still polling.

```json
{"cursor": 9865, "replay_floor": 9900, "reported_at_ms": 1796306400123}
```

The dashboard reports expiry at the time of the venue report. A cursor equal
to the floor is retained. Lag is the highest commit observed in the latest
health replies minus the reported cursor. A cursor ahead of that observation
is flagged separately. Three collector intervals without a new sample or
venue report mark the corresponding data stale.

## Manage markets

Enable `--market-catalog-report /var/lib/lightfin-status/markets.json` on all
voters so catalog publication continues after leadership changes. Create the
parent directory for the engine service user. In a multi-voter cluster,
followers sample their committed catalogs every two seconds. A background
thread publishes each JSON file atomically. Forward each voter's file to a
separate path on the operations host, preserving its report timestamp and
replacing the destination atomically. Set `market_catalog_report` on the
corresponding voters in `admin.json`.

The dashboard displays the catalog with the highest reported WAL sequence.
It marks the catalog stale after three collector intervals or six seconds,
whichever is longer. Clocks on the voters and operations host should be
synchronized. Use new report paths when pointing the dashboard at an
isolated restoration or a new WAL history.

For commands, allocate a fresh, dedicated gateway ID and grant it only
`market_administration` on every voter. Set the source IP to the operations
host's private command-network address.

```toml
[[gateway]]
venue_id = 49
source_ips = ["10.0.2.15"]
permissions = ["market_administration"]
```

Provision a new empty audit file owned by the dashboard service user on
durable operations storage. This shell command fails if the file already
exists.

```sh
(set -C; umask 077; : > /var/lib/lightfin-admin/market-audit.jsonl)
```

Add this top-level property to `admin.json`.

```json
"market_administration": {
  "gateway_id": 49,
  "audit_file": "/var/lib/lightfin-admin/market-audit.jsonl",
  "operators": ["alice@example.com"]
}
```

The operator API listens on loopback when market administration is enabled.
Run it on a trusted operations host behind an authenticated HTTPS proxy.
Have the proxy remove all incoming `X-Lightfin-Operator` headers and set one
from the authenticated identity. Keep the dashboard and API on the same
origin. The API grants writes and audit access only to identities in
`operators`. The dashboard and CLI use the same API and proxy.

From the CLI, use your deployment's normal proxy authentication with
`GET /api/markets` to read the catalog and recent receipts. Submit a command
as JSON to `POST /api/markets/actions` with a unique `Idempotency-Key`.

```sh
curl --fail-with-body https://ops.example.com/api/markets/actions \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: maintenance-842-pause-42' \
  --data '{"action":"pause","market_id":42}'
```

Actions `pause`, `resume` and `retire` take `market_id`. Retirement requires
a paused market with no resting orders. The engine checks that requirement
at commit and permanently reserves a retired market's ID and symbol.
For `list`, send a `definition` with these fields. The decimal strings are
unsigned integers in units of 1e-8. Zero leaves an optional risk limit
unbounded. The dashboard accepts the equivalent human-readable decimals.

```json
{
  "action": "list",
  "definition": {
    "market_id": 42,
    "symbol": "BTC-EUR",
    "tick_size": "1000000",
    "lot_size": "10000",
    "min_order_size": "100000",
    "max_order_quantity": "0",
    "min_price": "0",
    "max_price": "0",
    "max_orders": 10000,
    "max_price_levels": 1000
  }
}
```

HTTP 202 returns the durable submission while it awaits receipt. Retry
with the same key, action, and operator to retrieve the same submission.
HTTP 200 contains the committed result and WAL sequence, including for a
committed business rejection. The catalog can take another collection pass
to reflect a successful action. `GET /api/markets` shows the 20 most recent
submissions for authorized operators, including any pending action.

The service records the authenticated identity, action and gateway sequence
before transmission. It retries one pending action across voters using the
same gateway sequence, then appends the committed outcome and WAL sequence
to the audit. Keep one audit writer and one gateway ID for this stream.
Preserve the audit with the gateway across restarts. If the file is lost or
the engine reports an expired receipt or a sequence mismatch, reconcile the
pending action against the committed history before provisioning a fresh
stream. A pending action blocks later submissions until its outcome is
known.

## Run recovery jobs

Place the operator API and recovery worker on operations infrastructure. The
worker invokes the matching `lightfin-recovery` binary for committed WAL
copy and replay. Build it with the same engine release as the retained
archives.

```sh
cargo build --locked --release -p lightfin-server --bin lightfin-recovery
```

Provision a private, durable jobs directory outside the UI directory. Keep
the archives, binaries, venue configs, and adapter executables under
operations control. Use one admin instance per jobs directory. Add a
top-level `recovery` property to `admin.json`.

```json
"recovery": {
  "jobs_dir": "/var/lib/lightfin-admin/recovery",
  "recovery_binary": "/opt/lightfin/bin/lightfin-recovery",
  "operators": ["alice@example.com"],
  "approvers": ["bob@example.com"],
  "plans": {
    "venue-a-orders": {
      "venue_config": "/srv/lightfin-recovery/venue.toml",
      "adapter": "/opt/lightfin/ops/venue-a-recovery",
      "source": {"kind": "rebuild_projection"}
    },
    "cluster-restore": {
      "venue_config": "/srv/lightfin-recovery/venue.toml",
      "adapter": "/opt/lightfin/ops/isolated-cluster-recovery",
      "source": {"kind": "restore_cluster", "archive": "/mnt/vault/backup-001"}
    }
  }
}
```

Recovery requires the same loopback listener and authenticated proxy as market
administration. The UI and CLI share the operator API. The `operators` list
grants launch access and the `approvers` list grants ingress approval. Both
roles can see job progress and the recorded requester and approver.

### Connect recovery to the venue and cluster

The adapter is a deployment-supplied executable. The worker calls it with
two arguments, the operation and the absolute job workspace path. Each
`work-<job-id>` directory contains the inputs, results and `job.log`. Return
zero only once the operation's verification has completed.

| Operation | Adapter contract |
| --- | --- |
| `capture` | For a projection plan without a configured `archive`, supply a stable, committed voter storage image in `capture/`. Use a suitable retained point when available and request a fresh snapshot only when required for this job. Follow the capture procedure in the [cluster recovery runbook](cluster-recovery.md#retain-a-recoverable-point). |
| `rebuild-projection` | Rebuild the venue's projection from `seed/` and `actual.tsv`, which describe the same committed WAL point. Publish the rebuilt state with its record-complete cursor. Restore venue-owned balances and positions from venue records and reconcile them before resuming the venue consumer. Handle replay from the rebuilt cursor with the venue's normal reliable recovery path. |
| `venue-report` | Write `expected.tsv` from the venue's independent records using the same format and WAL point as `actual.tsv`. |
| `start-isolated` | Fence the old voters and venue ingress. Seed fresh voters from `seed/` on a separate Raft network with fresh feed epochs. Verify a healthy quorum, a committed term barrier beyond the archive's index, and the restored voters' open orders and gateway sequences. Keep venue ingress and live feed consumers disconnected. |
| `reopen-ingress` | After the operator has approved, verify the exact isolated cluster, fencing, and reconciliation of gateway sequencers, projection cursors, and any commands committed beyond the archive point. Reopen ingress and resume consumers only after those checks. Follow the [restore and reconcile procedure](cluster-recovery.md#restore-and-reconcile). |

Use an immutable archive path for each configured recovery point. Projection
plans may specify an `archive` to use it directly. Cluster restore plans
require an off-cluster archive. Keep each plan, its executable, and the
associated inputs fixed while a job is active.

The worker compares independent and restored WAL points, open orders, and
gateway watermarks. A mismatch stops the job before isolated startup. A
matching comparison and verified isolated startup move the job to
`awaiting_approval`. The two TSV files remain available for investigating
differences. Run adapters under the operations service so its process
manager can stop their subprocesses during shutdown.

Job records persist across dashboard restarts. A queued job can run on
restart. An interrupted preparation job requires inspection of its
workspace before submitting a new job. A job interrupted while reopening
ingress is marked `ingress_uncertain` and blocks further jobs for that plan.
Verify the state of ingress on the operations infrastructure before
resolving the cutover.

### Use the CLI

Use your deployment's normal proxy authentication for the following
requests. Reuse the same idempotency key when retrying a launch for the same
plan as the same operator.

```sh
curl --fail-with-body https://ops.example.com/api/recovery

curl --fail-with-body https://ops.example.com/api/recovery/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: recovery-842' \
  --data '{"plan":"cluster-restore"}'

curl --fail-with-body https://ops.example.com/api/recovery/jobs/recovery-842

curl --fail-with-body https://ops.example.com/api/recovery/jobs/recovery-842/approve \
  -H 'Content-Type: application/json' \
  --data '{"reopen_ingress":true}'
```

The launch and approval endpoints return HTTP 202 after saving the decision.
Poll the job until it reaches the required phase. `/api/recovery` includes
all active jobs and the 20 most recent finished jobs. Fetch older jobs by ID.

## Measure collection overhead

Compare collection off and on in otherwise identical runs. Keep forwarding
and venue reporting active in both cases, enable both engine feeds, and
run the cluster with `--sync-level data` and its normal checkpoint interval.
Use the same representative order workload, warmup, in-flight window, and
targets. Alternate off and on runs and record committed commands per second,
send-to-commit p99.9, and the collector cadence. Use the load and reporting
procedure in the [cluster benchmark runbook](ec2-cluster.md).
The [EC2 comparison](performance-experiments.md#dashboard-collection-overhead)
records the results for health, checkpoint and projection collection at the
default five-second interval.
