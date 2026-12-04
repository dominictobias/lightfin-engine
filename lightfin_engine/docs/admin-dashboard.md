# Admin dashboard

`lightfin-admin` runs one status collector and serves a React dashboard and a
read-only JSON endpoint from the same cache. Run it on operations
infrastructure with private UDP access to the voter command addresses. The
collector sends at most one unsequenced health request per voter each pass. It
waits five seconds between passes by default. Browser and CLI requests only
read the cache, and the collector reads checkpoint and projection reports from
local files on the operations host.

The dashboard shows a leader when a ready voter reports that it is serving
as leader and a majority of configured voters report the same leader in the
highest observed term.

## Build and run

From `lightfin_engine/`, build the UI with Node.js 24 and npm, then build the
Rust binary.

```sh
npm --prefix crates/admin/ui ci
npm --prefix crates/admin/ui run build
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
directory. The dashboard needs no command-plane gateway grant. Fetch the
same status for a CLI with `curl -fsS http://127.0.0.1:8080/api/status`.
WAL indexes, voter IDs, and Raft terms are decimal strings in the response
to preserve their full `u64` range in browsers.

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

## Measure collection overhead

Compare collection off and on in otherwise identical runs. Keep forwarding
and venue reporting active in both cases, enable both engine feeds, and
run the cluster with `--sync-level data` and its normal checkpoint interval.
Use the same representative order workload, warmup, in-flight window, and
targets. Alternate off and on runs and record committed commands per second,
send-to-commit p99.9, and the collector cadence. Use the load and reporting
procedure in the [cluster benchmark runbook](ec2-cluster.md).
The [EC2 comparison](performance-experiments.md#dashboard-collection-overhead)
records the results at the default five-second interval.
