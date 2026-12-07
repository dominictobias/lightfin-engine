# Admin dashboard

`lightfin-admin` runs one status collector and serves a React dashboard and a
JSON API from the same cache. Run it on operations
infrastructure with private UDP access to the voter command addresses. The
collector sends at most one unsequenced health request per voter each pass.
Use `--poll-seconds` to change the default five-second pause between passes.
The collector reads checkpoint,
projection, and optional market catalog reports from local files on the
operations host.

The dashboard shows a leader when a ready voter reports that it is serving
as leader and a majority of configured voters report the same leader in the
highest observed term.

## Build and run

From `lightfin_engine/`, build the UI with Bun, then build the
Rust binary. The build host needs a C compiler to build bundled SQLite.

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
    {
      "id": 1,
      "command_address": "10.0.1.11:9000",
      "checkpoint_log": "/srv/lightfin-status/voter-1.json"
    },
    {
      "id": 2,
      "command_address": "10.0.1.12:9000",
      "checkpoint_log": "/srv/lightfin-status/voter-2.json"
    },
    {
      "id": 3,
      "command_address": "10.0.1.13:9000",
      "checkpoint_log": "/srv/lightfin-status/voter-3.json"
    }
  ],
  "projections": [
    {
      "name": "Venue A balances",
      "report_file": "/srv/lightfin-status/venue-a-balances.json"
    }
  ]
}
```

```sh
target/release/lightfin-admin --config admin.json --ui-dir crates/admin/ui/dist
```

With the example config, open `http://127.0.0.1:8080/` on the admin host
or fetch the same status with `curl -fsS http://127.0.0.1:8080/api/status`.
Keep report files outside the UI directory. Status collection needs no
command-plane gateway grant. The status endpoint returns HTTP 503 until
the first sample is ready. WAL indexes, voter IDs, and Raft terms are
decimal strings to preserve their full `u64` range in browsers.

### Install on an operations host

Use a Linux operations host separate from the Raft voters. One service runs
the dashboard, operator API, collector, and configured recovery worker.
Build the binary and UI as above for the operations host, and stage the
completed `admin.json` alongside them.
[`lightfin-admin.service`](../deploy/systemd/lightfin-admin.service)

Use absolute paths for report files, state, archives, and recovery adapters.
The service account needs read access to the report files and archives,
along with permission to run the configured recovery tools and adapters.

From `lightfin_engine/` on the operations host, install the service and its
files. Use durable storage for `/var/lib/lightfin-admin`.

```sh
getent passwd lightfin-admin >/dev/null || \
  sudo useradd --system --user-group --no-create-home lightfin-admin
sudo install -d -m 0755 /etc/lightfin /usr/local/share/lightfin-admin
sudo install -d -m 0700 -o lightfin-admin -g lightfin-admin \
  /var/lib/lightfin-admin /var/lib/lightfin-admin/state /var/lib/lightfin-admin/recovery
sudo install -m 0640 -g lightfin-admin admin.json /etc/lightfin/admin.json
sudo install -m 0755 target/release/lightfin-admin /usr/local/bin/lightfin-admin
sudo cp -R crates/admin/ui/dist/. /usr/local/share/lightfin-admin/
sudo install -m 0644 deploy/systemd/lightfin-admin.service /etc/systemd/system/
```

For local accounts, set `state_dir` to `/var/lib/lightfin-admin/state`. When
enabling recovery, use that same `state_dir` and set `jobs_dir` to
`/var/lib/lightfin-admin/recovery`. Run any required account bootstrap or
market audit initialization as `sudo -u lightfin-admin` with the installed
binary and config. Point the HTTPS proxy on the operations host to
`127.0.0.1:8080` and configure authentication as described below.

```sh
sudo systemd-analyze verify /etc/systemd/system/lightfin-admin.service
sudo systemctl daemon-reload
sudo systemctl enable --now lightfin-admin.service
sudo journalctl -u lightfin-admin.service -n 30 --no-pager
```

Open the dashboard through the proxy after the first collector pass. Check
that the status sample refreshes, all configured voters report their health,
and an authorized operator can see any configured recovery plans.

### Authenticate shared access

Keep the dashboard and API on the same HTTPS origin. The admin server
requires a loopback listener when local accounts, market administration,
or recovery are enabled.

- **Local accounts.** Configure `local_accounts` and use the HTTPS proxy for
  TLS termination. Lightfin requires a browser session for status and
  operator APIs and uses its account ID to check operator permissions.
  See [Use local operator accounts](#use-local-operator-accounts).
- **Proxy authentication.** Leave `local_accounts` unset and have the proxy
  authenticate requests to the UI and API. Strip all incoming
  `X-Lightfin-Operator` headers and set one with the authenticated identity.
  Supply your deployment's proxy credentials when running the API examples.

### Store and back up admin state

If you enable local accounts or recovery, create a private directory on
durable storage owned by the admin service user with mode `0700`. Keep it
outside the static UI directory. Add `state_dir` as a top-level property in
`admin.json`.

```json
"state_dir": "/var/lib/lightfin-admin/state"
```

Lightfin stores accounts, invitations, and recovery job records and approvals
together in `admin.sqlite`. Run the backup command as the admin service user.
Use an existing writable backup directory outside the static UI directory.
The service can stay running.

```sh
sudo -u lightfin-admin lightfin-admin --config /etc/lightfin/admin.json \
  backup --output-dir /srv/lightfin-backups
```

The command prints the path to a new private `admin-backup-*` directory.
It contains `admin.sqlite` when local accounts or recovery are enabled
and `market-audit.sqlite` when market administration is enabled.
Each database is a consistent SQLite snapshot taken at its own point in time.
Retain the database copies off the admin host alongside the associated
recovery workspaces and archives, which are backed up separately.

Stop the service before restoring the database into a clean state directory.
Point `state_dir` to the restored directory and restore recovery workspaces to
their original `jobs_dir` path. Review account revocations, key changes,
invitation decisions, and recovery work that followed the backup before
restarting. Queued or approved recovery jobs can run at startup. Restore the
[market audit](#back-up-and-restore-the-market-audit) separately.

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
the origin timestamp. Keep info logging enabled for `lightfin_consensus`
on the voters. The following command shows the record format on a voter.
It also works against a forwarded journal on the operations host.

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
{ "cursor": 9865, "replay_floor": 9900, "reported_at_ms": 1796306400123 }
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

Add this top-level property to `admin.json`.

```json
"market_administration": {
  "gateway_id": 49,
  "audit_database": "/var/lib/lightfin-admin/market-audit.sqlite",
  "operators": ["alice@example.com", "bob@example.com", "carol@example.com"],
  "approvals_required": {"list": 1, "pause": 0, "resume": 1, "retire": 2}
}
```

For an unused gateway, create the audit database as the dashboard service
user before starting the dashboard. Place it on writable, durable operations
storage outside the static UI directory. The command fails if the configured
path already exists.

```sh
lightfin-admin --config /etc/lightfin/admin.json init-market-audit
```

The API grants writes and audit access to identities in `operators`. Use
the exact account IDs in local mode or the authenticated identities set by
the proxy in proxy mode.

Set `approvals_required` independently for `list`, `pause`, `resume`,
and `retire`. Each defaults to zero, which makes the request eligible for
the worker immediately. A positive count requires that many distinct
identities from `operators`, excluding the requester. Startup validates
that every requester has enough eligible approvers.

Deployments using proxy authentication can use it from the CLI with
`GET /api/markets` to read the catalog and recent receipts. Submit a command
as JSON to `POST /api/markets/actions` with a unique `Idempotency-Key`.

```sh
curl --fail-with-body https://ops.example.com/api/markets/actions \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: maintenance-842-resume-42' \
  --data '{"action":"resume","market_id":42}'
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

HTTP 202 returns the durable submission while it awaits approvals or an
engine receipt. The receipt's `submission.approval` shows the saved
`required` count and the `decisions` recorded so far. Counts are set at
submission, so configuration changes apply to new requests. Each vote is
authorized when cast. Retry with the same key, action, and operator to
retrieve the same submission.
HTTP 200 contains the committed result and WAL sequence, including for a
committed business rejection. The catalog can take another collection pass
to reflect a successful action. `GET /api/markets` shows the 20 most recent
submissions for authorized operators, including any pending action.

To approve, sign in as another authorized operator and use the dashboard or
send a POST with the request ID. Retrying as an operator whose vote was
already recorded returns the current receipt.

```sh
curl --fail-with-body https://ops.example.com/api/markets/actions/maintenance-842-resume-42/approve \
  -H 'Content-Type: application/json' \
  --data '{"approve":true}'
```

The service records the authenticated identity, action and gateway sequence
before transmission. It retries one pending action across voters using the
same gateway sequence, then commits the outcome and WAL sequence to the
audit database. A pending action blocks later submissions until its outcome
is known. Keep one audit writer and preserve the database with its gateway
ID across restarts.

### Back up and restore the market audit

The [admin backup command](#store-and-back-up-admin-state) captures the
gateway ID, submissions, approvals, and receipts together in
`market-audit.sqlite`. Retain copies off the admin host.

Stop the dashboard and fence the market administration gateway before a
restore. Restore the backup in a clean directory owned by the dashboard
service user and set `audit_database` to the restored file. Keep the original
`gateway_id`. Before reopening the gateway, verify that the backup includes
all acknowledged submissions and approvals and that its receipts agree with
the engine's committed history. The dashboard resumes any approved pending
action with its original gateway sequence. If the engine already committed
it, the engine returns the retained receipt. Requests with saved receipts
replay by their original idempotency keys.

Keep the gateway fenced if the backup is stale, the audit is missing, or
the engine reports an expired receipt or sequence mismatch. Reconcile the
audit and pending action against committed engine history before resuming
the stream. Provision an empty database only for a fresh gateway ID.

## Use local operator accounts

Local accounts use ML-DSA-65 keys generated in the operator's browser.
Operators need the HTTPS dashboard and a browser that supports ML-DSA
Web Crypto, such as a current Chromium browser. An operating-system
administrator bootstraps the first invitation administrator with the
`lightfin-admin` CLI. That account can invite others from the dashboard.
[Browser implementation status](https://github.com/WICG/webcrypto-modern-algos/issues/25)

Configure the [shared admin state directory](#store-and-back-up-admin-state)
for public keys, invitation hashes, and invitation history and votes.
Sign-in challenges expire after two minutes and sessions expire after eight
hours. A fresh sign-in replaces the account's previous session. An admin
server restart requires all operators to sign in again.

Add this top-level property to `admin.json`, using the exact HTTPS origin
operators open in the browser, without a trailing slash.

```json
"local_accounts": {
  "origin": "https://ops.example.com",
  "invitation_approvals_required": 2
}
```

Run the HTTPS proxy and the admin server on the operations host. Use
Lightfin's loopback listener as the proxy upstream. In local mode, the
admin APIs require a session and use the account ID from that session for
operator identity. Assign those same IDs in the market and recovery role
lists.

As the admin service user, bootstrap the first invitation administrator.
The command prints a one-use invitation code. Bootstrap requires zero
enrolled invitation administrators. Rerun it for the same account to
replace an unclaimed bootstrap code.

```sh
lightfin-admin --config /etc/lightfin/admin.json bootstrap alice@example.com
```

Share the invitation privately with Alice. It expires after 24 hours and
can be used once. Alice opens the dashboard, chooses **Set up account**,
and enters the ID and invitation. The browser generates a 24-word
sign-in phrase and three independent recovery codes. Alice saves them
and confirms two numbered words to complete setup. On her next visit she
uses **Sign in** with the same account ID and phrase. The browser signs a
one-time challenge, and the phrase and recovery codes remain local.
Enter them only on the admin dashboard's trusted origin.

Under **Account invitations**, Alice enters the new account ID and clicks
**Request invitation**. Select **Can manage invitations** to grant the
recipient the ability to request, approve, and issue invitations after
enrollment. Market and recovery permissions come from the corresponding
operator lists in `admin.json`.

`invitation_approvals_required` defaults to one. At request time Lightfin
saves the smaller of that setting and the number of enrolled invitation
administrators other than the requester. Zero lets the requester issue
the code immediately. With a positive count, other administrators use
**Approve invitation**. Each eligible account can vote once.

When the request is ready, the requester clicks **Issue invitation code**
and shares the code privately. Each issued code expires after 24 hours
and is consumed at enrollment. **Replace invitation code** immediately
invalidates an unused code and starts a new 24-hour window. Re-inviting a
revoked account keeps the previous request and its votes in the dashboard.

**Recover account** accepts any one recovery code and issues a new
sign-in phrase and three new codes. This invalidates the old phrase, the
entire previous batch, and the previous session. If a response is lost
after recovery, try signing in with the newly saved phrase.

Revoke an account to invalidate its keys and session. If the operator
still needs access, verify their identity and issue a new invitation for
the same account ID from the dashboard. The revoke command also clears
an abandoned invitation so a manager can submit a new request.

```sh
lightfin-admin --config /etc/lightfin/admin.json revoke alice@example.com
```

## Run recovery jobs

Place the operator API and recovery worker on operations infrastructure. The
worker invokes the matching `lightfin-recovery` binary for committed WAL
copy and replay. Build it with the same engine release as the retained
archives and install it at the path configured as `recovery_binary`.

```sh
cargo build --locked --release -p lightfin-server --bin lightfin-recovery
```

Provision a private, durable jobs directory outside the UI directory for
recovery workspaces and logs. Keep archives, binaries, venue configs, and
adapter executables under operations control. Use one recovery worker per
jobs directory and per shared admin database. Configure the
[shared admin state directory](#store-and-back-up-admin-state) for job
metadata and approvals, then add a top-level `recovery` property to `admin.json`.

```json
"recovery": {
  "jobs_dir": "/var/lib/lightfin-admin/recovery",
  "recovery_binary": "/opt/lightfin/bin/lightfin-recovery",
  "operators": ["alice@example.com"],
  "approvers": ["bob@example.com", "carol@example.com"],
  "approvals_required": {
    "rebuild_projection": 0,
    "restore_cluster": 1,
    "reopen_ingress": 2
  },
  "plans": {
    "venue-a-orders": {
      "venue_config": "/srv/lightfin-recovery/venue.toml",
      "adapter": "/opt/lightfin/ops/venue-a-recovery",
      "source": {"kind": "rebuild_projection"}
    },
    "cluster-restore": {
      "venue_config": "/mnt/lightfin-vault/archive-<capture-id>/venue.toml",
      "adapter": "/opt/lightfin/ops/isolated-cluster-recovery",
      "source": {"kind": "restore_cluster", "archive": "/mnt/lightfin-vault/archive-<capture-id>"}
    }
  }
}
```

Recovery uses the same loopback listener and authentication mode as market
administration. The `operators` list grants launch access and `approvers`
grants approval access. Both roles can see job progress and recorded
decisions. Each stage counts distinct eligible approvers, excluding the
original requester. Startup checks that each configured plan has enough
eligible approvers.

Set `approvals_required` for projection rebuild and cluster restore
launches and for reopening ingress after a restore. Launches default to
zero approvals and reopening defaults to one. A job saves both applicable
counts when created. A vote for launching a restore counts toward that
stage and each ingress vote must be submitted separately. Job responses
show the counts and recorded decisions in `launch_approval` and
`ingress_approval` (which is null for projection rebuilds).

### Connect recovery to the venue and cluster

The adapter is a deployment-supplied executable. The worker calls it with
two arguments, the operation and the absolute job workspace path. Each
`work-<job-id>` directory contains the inputs, results and `job.log`. Return
zero only once the operation's verification has completed.

| Operation            | Adapter contract                                                                                                                                                                                                                                                                                                                                                                 |
| -------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `capture`            | For a projection plan without a configured `archive`, supply a stable, committed voter storage image in `capture/`. Use a suitable retained point when available and request a fresh snapshot only when required for this job. Follow the capture procedure in the [cluster recovery runbook](cluster-recovery.md#retain-a-recoverable-point).                                   |
| `rebuild-projection` | Rebuild the venue's projection from `seed/` and `actual.tsv`, which describe the same committed WAL point. Publish the rebuilt state with its record-complete cursor. Restore venue-owned balances and positions from venue records and reconcile them before resuming the venue consumer. Handle replay from the rebuilt cursor with the venue's normal reliable recovery path. |
| `venue-report`       | Write `expected.tsv` from the venue's independent records using the same format and WAL point as `actual.tsv`.                                                                                                                                                                                                                                                                   |
| `start-isolated`     | Fence the old voters and venue ingress. Seed fresh voters from `seed/` on a separate Raft network with fresh feed epochs. Verify a healthy quorum, a committed term barrier beyond the archive's index, and the restored voters' open orders and gateway sequences. Keep venue ingress and live feed consumers disconnected.                                                     |
| `reopen-ingress`     | After any required approvals are recorded, verify the exact isolated cluster, fencing, and reconciliation of gateway sequencers, projection cursors, and any commands committed beyond the archive point. Reopen ingress and resume consumers only after those checks. Follow the [restore and reconcile procedure](cluster-recovery.md#restore-and-reconcile).                  |

Use the published `archive-*` directory for each retained recovery point and
use its `venue.toml` for the matching configuration. Projection plans may
specify an `archive` to use it directly. Cluster restore plans require an
off-cluster archive. Keep each plan, its executable, and the associated inputs
fixed while a job is active.

Jobs with a positive launch count start in `awaiting_launch_approval`.
The required votes move them to `queued`, where the worker can start.
The worker compares independent and restored WAL points, open orders, and
gateway watermarks. A mismatch stops the job before isolated startup. A
matching comparison and verified isolated startup let the worker reopen
ingress immediately when its count is zero. A positive count moves the job
to `awaiting_approval` until those separate votes are recorded.
The two TSV files remain available for investigating
differences. Run adapters under the operations service so its process
manager can stop their subprocesses during shutdown.

Job records persist across dashboard restarts. An interrupted preparation
job requires inspection of its workspace before submitting a new job. A job
interrupted while reopening ingress is marked `ingress_uncertain`
and blocks further jobs for that plan.
Verify the state of ingress on the operations infrastructure before
resolving the cutover.

### Use the CLI

These requests use the deployment's proxy authentication. Reuse the same
idempotency key when retrying a launch for the same plan as the same
operator.

```sh
curl --fail-with-body https://ops.example.com/api/recovery

curl --fail-with-body https://ops.example.com/api/recovery/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: recovery-842' \
  --data '{"plan":"cluster-restore"}'

curl --fail-with-body https://ops.example.com/api/recovery/jobs/recovery-842

curl --fail-with-body https://ops.example.com/api/recovery/jobs/recovery-842/approve-launch \
  -H 'Content-Type: application/json' \
  --data '{"approve":true}'

curl --fail-with-body https://ops.example.com/api/recovery/jobs/recovery-842/approve \
  -H 'Content-Type: application/json' \
  --data '{"reopen_ingress":true}'
```

The launch and approval endpoints return HTTP 202 after saving the decision.
Repeat an approval as the same operator to retrieve the current job.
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
