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

From `lightfin_engine/`, build the UI and binary with Bun and Cargo. The build
host needs a C compiler to build bundled SQLite.

```sh
./deploy/build-admin.sh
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
completed `admin.json` alongside them. Use durable storage for
`/var/lib/lightfin-admin`.

Use absolute paths for report files, state, archives, and recovery adapters.
The service account needs read access to the report files and archives,
along with permission to run the configured recovery tools and adapters.

For local accounts, set `state_dir` to `/var/lib/lightfin-admin/state`. When
enabling recovery, use that same `state_dir` and set `jobs_dir` to
`/var/lib/lightfin-admin/recovery`.

From `lightfin_engine/` on the operations host, install and start the service.

```sh
sudo ./deploy/install-systemd.sh admin target/release/lightfin-admin \
  admin.json crates/admin/ui/dist
```

If the service account needs access grants or you need to provision the
market audit first, put
`--stage-only` before `admin`. Run provisioning commands as
`sudo -u lightfin-admin` with the installed binary and config, then enable the
service with `sudo systemctl enable --now lightfin-admin.service`.

Point the HTTPS proxy to `127.0.0.1:8080` and configure authentication as
described below. After the first collector pass, check through the proxy that
the status sample refreshes, all configured voters report their health, and
an authorized operator can see any configured recovery plans.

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
journalctl -u lightfin.service --no-pager --output=json \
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
Web Crypto, such as a current Chromium browser. The first administrator
creates their account in the browser and can invite others from the dashboard.
[Browser implementation status](https://github.com/WICG/webcrypto-modern-algos/issues/25)

### Get started with the first administrator

Configure the [shared admin state directory](#store-and-back-up-admin-state)
for public keys and invitation records. Give it mode `0700` and make it
owned by the admin service user.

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

Start or restart the admin server. When it starts with zero enrolled users,
it writes a one-time code to `setup-code` in the configured `state_dir`.
Read it on the admin host as the admin service user, using the path from
your configuration. For the example state directory, run:

```sh
sudo -u lightfin-admin cat /var/lib/lightfin-admin/state/setup-code
```

Open the configured HTTPS origin. In **Create the first administrator**,
choose an account ID and enter the setup code. If you have configured
market or recovery operator roles, use the account ID in the corresponding
operator list. Choose **Generate credentials** and save the 24-word sign-in
phrase and three recovery codes the browser creates. Confirm two numbered
words to finish setup and sign in.

The code is valid until an account enrolls or the admin server restarts.
A restart with zero enrolled users generates a fresh code. Share the code
privately with the person setting up the first administrator.

### Sign in and invite operators

On later visits, use **Sign in** with the same account ID and phrase. The
browser signs a one-time challenge. The phrase and recovery codes remain
local. Enter them only on the admin dashboard's trusted origin.

Sign-in challenges expire after two minutes and sessions expire after eight
hours. A fresh sign-in replaces the account's previous session. An admin
server restart requires all operators to sign in again.

Under **Account invitations**, enter the new account ID and click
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
The invited operator opens the dashboard, chooses **Set up account**, and
enters their account ID and invitation code.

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

If active users remain but none can manage invitations, the admin service
user can issue an invitation for a replacement invitation administrator.
Rerun the command for the same account to replace an unclaimed bootstrap
invitation.

```sh
lightfin-admin --config /etc/lightfin/admin.json bootstrap alice@example.com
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
    "pause_and_reconcile": 0,
    "reopen_ingress": 2
  },
  "plans": {
    "venue-a-orders": {
      "venue_config": "/srv/lightfin-recovery/venue.toml",
      "adapter": "/opt/lightfin/ops/venue-a-recovery",
      "source": {"kind": "rebuild_projection"}
    },
    "venue-a-reconcile": {
      "venue_config": "/srv/lightfin-recovery/venue.toml",
      "adapter": "/opt/lightfin/ops/venue-a-recovery",
      "source": {"kind": "pause_and_reconcile"}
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

Set `approvals_required` for projection rebuild, cluster restore, and pause
and reconcile launches, and for reopening ingress. Launches default to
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
| `pause-ingress`      | For a pause and reconcile plan, close customer ingress, stop gateway retries and queued submissions, and pause affected live feed application and settlement. Verify the venue gate and drain or account for in-flight work before returning. Make this operation idempotent and hold the gate closed across process restarts and job failures. |
| `capture`            | For a pause and reconcile plan, verify a healthy leader and capture an up-to-date voter into `capture/` while ingress stays closed. For a projection plan without a configured `archive`, supply a stable, committed voter storage image in `capture/`. Follow the capture procedure in the [cluster recovery runbook](cluster-recovery.md#retain-a-recoverable-point). |
| `rebuild-projection` | Rebuild the venue's projection from `seed/` and `actual.tsv`, which describe the same committed WAL point. Publish the rebuilt state with its record-complete cursor. Restore venue-owned balances and positions from venue records and reconcile them before resuming the venue consumer. Handle replay from the rebuilt cursor with the venue's normal reliable recovery path. |
| `venue-report`       | Write `expected.tsv` from the venue's independent records using the same format and WAL point as `actual.tsv`.                                                                                                                                                                                                                                                                   |
| `start-isolated`     | Fence the old voters and venue ingress. Seed fresh voters from `seed/` on a separate Raft network with fresh feed epochs. Verify a healthy quorum, a committed term barrier beyond the archive's index, and the restored voters' open orders and gateway sequences. Keep venue ingress and live feed consumers disconnected.                                                     |
| `reopen-ingress`     | After any required approvals, verify the target cluster and gate, reconcile the gateway sequencers, projection cursors, receipts, and executions through the current commit point, then resume consumers and reopen ingress. For an archive restore, also verify isolation and fencing of the old voters. Follow the [restore and reconcile procedure](cluster-recovery.md#restore-and-reconcile). |

Use the published `archive-*` directory for each retained recovery point and
use its `venue.toml` for the matching configuration. Projection plans may
specify an `archive` to use it directly. Cluster restore plans require an
off-cluster archive. Keep each plan, its executable, and the associated inputs
fixed while a job is active.

Jobs with a positive launch count start in `awaiting_launch_approval`.
The required votes move them to `queued`, where the worker can start.
The worker compares independent and restored WAL points, open orders, and
gateway watermarks. A mismatch stops a cluster restore before isolated
startup. Plans with command review enabled also verify the live recovery
target before entering the ingress approval stage. With zero required
ingress votes, the worker proceeds to the reopen adapter after verification.
A positive count moves the job to `awaiting_approval` until those separate
votes are recorded.
The two TSV files remain available for investigating
differences. Run adapters under the operations service so its process
manager can stop their subprocesses during shutdown.

Job records persist across dashboard restarts. An interrupted preparation
job requires inspection of its workspace before submitting a new job. A job
interrupted while reopening ingress is marked `ingress_uncertain`
and blocks further jobs for that plan.
Verify the state of ingress on the operations infrastructure before
resolving the cutover.

### Pause and reconcile a surviving cluster

Choose the configured **Pause and reconcile** plan under **Recovery** and
select **Pause and reconcile**. The venue adapter owns the gateway gate. The
worker closes it before taking a capture, then compares the WAL point, open
orders, and gateway watermarks. Use the job's **Download venue report** and
**Download engine report** links to inspect `expected.tsv` and `actual.tsv`.
An active restore or pause and reconcile job reserves ingress control. Use
the venue's direct ingress controls when an immediate stop is needed.

When the plan shows **Reconciliation needs review**, work through the
mismatches in the job. For plans without command review, resolve a mismatch
through the venue's recovery process, then launch a fresh job. The reopen
adapter verifies the current recovery state before opening the gate.

With proxy authentication, run the same workflow over HTTPS from the
terminal. Replace the origin and use your deployment's proxy credentials.
Reuse the launch key only when retrying the same request.

```sh
curl --fail-with-body https://ops.example.com/api/recovery/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: incident-842-reconcile' \
  --data '{"plan":"venue-a-reconcile"}'

curl --fail-with-body https://ops.example.com/api/recovery/jobs/incident-842-reconcile
```

After the comparison finishes, download and compare both reports.

```sh
job_url=https://ops.example.com/api/recovery/jobs/incident-842-reconcile
curl --fail-with-body "$job_url/reports/expected.tsv" --output expected.tsv
curl --fail-with-body "$job_url/reports/actual.tsv" --output actual.tsv
diff -u expected.tsv actual.tsv
```

After completing the venue checks, each eligible approver can record a vote
while the job is in `awaiting_approval`.

```sh
curl --fail-with-body "$job_url/approve" \
  -H 'Content-Type: application/json' \
  --data '{"reopen_ingress":true}'
```

### Enable operator command reconciliation

Set `"review_commands": true` on a pause and reconcile or restore plan and
implement the two adapter operations below. A pause and reconcile job
opens the queue after its initial snapshot comparison. A restore job
first verifies the seed and starts the isolated cluster. The original TSVs
remain available as the initial comparison.

Operators compare the venue and engine records on each row. **Resubmit**
is available for the gateway's next expected sequence. After confirmation,
the worker records the action, runs the adapter, saves the result, and
refreshes the queue. Address gaps and fill or settlement discrepancies
through the venue's recovery process, then select **Recheck venue records**.
The job keeps exclusive control of ingress through review and verification.

#### Adapter operations

The adapter writes a single JSON object to stdout and logs to stderr. Keep
customer ingress closed, normal gateway sends stopped, and affected live
feed application and settlement paused throughout review and resubmission.

`review-commands WORKSPACE` reads the healthy recovery target and independent
venue records. Include mismatches for receipts, commands, executions,
orders, positions, balances, or cursors that require attention. Emit
`"verified": true` with an empty list only after verifying the target,
venue records, gateway sequences, and projection and settlement state
through the current committed point. Return an empty list with
`"verified": false` if verification is still pending. Limit the JSON to
256 KiB. If more rows are waiting, return a prioritized subset and keep
`verified` false. Report order and receipt details suitable for operators.

```json
{
  "verified": false,
  "mismatches": [
    {
      "id": "gateway-2-command-4",
      "summary": "Order placement missing",
      "venue": "Committed order 2:4",
      "engine": "Command absent from recovered history",
      "command": {
        "gateway_id": 2,
        "sequence": "4",
        "next_expected_sequence": "4"
      }
    }
  ]
}
```

Use a unique, stable row ID of up to 64 ASCII letters, digits, hyphens, or
underscores. Use `"command": null` for rows without a verified saved command.
Encode command sequences as decimal strings. The candidate ID must bind to
the exact saved bytes and the recovery target. Report at most one eligible
command per gateway.

`resubmit-command WORKSPACE ACTION_ID MISMATCH_ID GATEWAY_ID SEQUENCE`
uses the original bytes from the venue's durable command history. Before
sending, verify the target history and leader, the closed gate, the exact
saved command identity, and the gateway's next expected sequence. Serialize
with other senders and send through the recovery path while the gate is
closed. Record the outcome durably under the job and action ID. On a
repeat, retrieve the saved result or resolve the original attempt using
engine and venue records before sending again. A lost response can mean
the original attempt committed. Use the actual committed receipt,
including business rejections, to report `{"status":"committed","receipt":"…"}`.
Use `{"status":"not_sent","reason":"…"}` only when the adapter knows the
original attempt did not send. Keep the result within 4 KiB. On an uncertain
outcome, return a failure. **Retry reconciliation action** preserves the
original dispatch ID and resumes the review from any result already recorded.

#### Operator API

POST to `/api/recovery/jobs/{id}/reconcile` with an `Idempotency-Key`.
Use the revision in the job's `command_review` and the selected mismatch ID.

```json
{"action":"resubmit","revision":"initial","mismatch_id":"gateway-2-command-4"}
```

Use `{"action":"refresh","revision":"initial"}` to recheck the queue, or a
null revision if the initial check failed before returning rows. Retry an
unfinished action with `{"action":"retry","action_id":"…"}`, using the ID in
`review_action` and a new request key. Reuse the same request key if the
HTTP response to any request is lost. After successful verification, the
job proceeds through the configured ingress approval and rechecks the
venue before opening the gate.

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
