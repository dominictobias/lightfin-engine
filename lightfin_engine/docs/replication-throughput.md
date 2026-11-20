# Restoring throughput to the replicated path (Option A)

Status: in progress. This is the plan of attack for closing the gap between
single-node committed throughput and three-node quorum-committed throughput,
**without changing the safety model** (RPO = 0 under the failure model in
`replication.md`). It does not drop consensus and it does not adopt the
sequencer / primary-backup redesign (Option B); both are deliberately out of
scope here.

### Progress

- **Config fix — done** (commit "Fix raft message batching…"). `max_size_per_msg`
  `0 -> 1 MiB`, `max_inflight_msgs` `256 -> 1024`. ~15-17x on the decoupled
  path. See the diagnosis below.
- **A1 (decouple the driver) — done.** `DriverService` runs the `ReplicaDriver`
  on its own thread (a 2-worker runtime) behind `DriverShared` atomics + a
  committed-entry channel; `main.rs`'s matching loop no longer `.await`s the
  driver. New `tests/service.rs` proves 3-node commit + follower convergence
  through the service. End-to-end committed throughput through the real service
  path: **~39 K/s** (page-cache), up from the coupled baseline's 10.5 K/s — the
  full ~4x the diagnosis predicted. All torture/cluster suites green in release.
  - *Note:* the torture suite uses wall-clock deadlines and is timing-flaky
    under heavy **parallel debug** load (`cargo test --workspace` in debug). It
    is rock-solid in release (6/6 repeated runs) and when run alone in debug
    (12/12). Run the heavy timing suites in release (or with bounded
    `--test-threads`); the one clearly-tight deadline (a 2 s ENOSPC bound) was
    widened to `DRIVE_TIMEOUT`.
- **Next:** transport bake-off, on a real multi-host LAN (A3).

## The diagnosis

Measured on this machine (`README.md`, committed-throughput bench):

| Path | Sync | Throughput |
| --- | --- | --- |
| Single-node, pipelined | `page-cache` | ~2.2 M/s |
| Single-node, pipelined | `data` (fsync) | ~814 K/s |
| Three-node Raft | `data` | ~2.5 K/s |
| Three-node Raft | `page-cache` | ~3.2 K/s |

The page-cache row is the proof: removing **every follower fsync** recovers only
**~1.3x**. So the ~700x cliff from 2.2 M/s to 3.2 K/s is not durability, not the
disk, not fsync. It is the consensus *machinery* — how proposals become Raft
`ready()` cycles, cross the wire, and come back as commit-index advances. For
comparison, Aeron Cluster (the same idea — Raft over a replicated input log)
sustains 1 M+/s on comparable hardware. The concept is right; this integration
is ~300x short of where it should land.

### Root cause — MEASURED, not assumed

The pre-diagnosis hypotheses below (cooperative thread, inline poll, TCP) were
mostly **wrong**. Instrumenting the driver (per-poll counters + commit-advance
gap tracing, `LIGHTFIN_TRACE_COMMIT`) found the real cause:

> **raft-rs's `max_size_per_msg` default is `0`, and its `limit_size` treats a
> `0` limit as "exactly one entry per `MsgAppend`".** So the leader shipped
> **one log entry per message**, and `max_inflight_msgs` (default `256`) then
> capped the leader to 256 un-acked single-entry messages before it stalled for
> acks. Commit advanced in waves of exactly `256`, each wave ~20-110 ms apart —
> i.e. ~80 single-entry round-trip waves to commit 8192 commands. That is the
> entire ~2.5-3.3K/s ceiling.

How the measurements ruled out everything else:

- **Not fsync / durability.** `page-cache` (no follower fsync) cut follower
  append from ~10 ms to ~0.37 ms — a 27x drop — and throughput barely moved
  (2.5K -> 2.7K). Durability was never the gate.
- **Not thread coupling (by itself).** A decoupled bench variant that lets the
  leader's driver self-pump independently of the submit loop did **not** help
  before the config fix (2.6K vs 2.3K). The driver was already polling
  70K-700K times/s; it was never poll-starved.
- **Not spin-starvation (much).** Replacing the busy `yield_now` spin with a
  short idle sleep gained only ~18%.
- **The tell:** only ~80 `ready()` cycles for 8192 commands, commit advancing
  in exact steps of 256.

**The fix** (`crates/consensus/src/driver.rs`): set `max_size_per_msg = 1 MiB`
and `max_inflight_msgs = 1024` on the raft `Config`. Two lines.

### Measured result of the fix

| Path | sync | before | after |
| --- | --- | --- | --- |
| Coupled (mirrors `main.rs` today) | `data` | 2.6K/s | **5.6K/s** |
| Coupled | `page-cache` | 3.3K/s | **10.5K/s** |
| Decoupled (mirrors `main.rs` after A1) | `data` | 2.6K/s | **~40K/s** |
| Decoupled | `page-cache` | 2.7K/s | **~43K/s** |

All torture + cluster safety suites remain green after the change.

### What this re-orders

The config fix (~15-17x on the decoupled path) is the big win and it is done.
It also **exposes the real secondary bottleneck**: with one entry per message
fixed, the coupled path (which pumps the driver sparsely — once per 256-command
submit batch in both the bench and `main.rs`) now lags the decoupled path ~4-7x.
So the original A1 (move the driver off the matching thread) is now justified by
evidence — it was *not* the binding constraint before, it *is* now. And only
after A1 is the transport cleanly isolated as the next limit (decoupled ~43K/s
vs single-node ~2.2M/s), which is where any Aeron / QUIC / tuned-TCP bake-off
belongs — on a real multi-host LAN, since loopback hides the very round-trip
latency those transports optimize.

### Superseded pre-diagnosis hypotheses (kept for the record)

1. "One cooperative OS thread does everything." Real, but second-order: the
   driver was never poll-starved. Relevant to A1, not the primary cause.
2. "Consensus polled inline with matching, serially." This is the coupling A1
   addresses — the *secondary* bottleneck the config fix exposed.
3. "TCP transport with task hops per message." The *tertiary* limit, only
   visible after A1. The place for the transport bake-off.

What is already correct and must be preserved:

- fsync is offloaded to the WAL group-commit writer thread; `storage.append`
  awaits the group-commit future rather than blocking the caller
  (`crates/consensus/src/lib.rs`).
- Followers replay the committed command stream through the same
  `EngineState::apply` as the leader — state-machine replication of inputs, not
  book deltas. This is the hard part and it is right.
- Every externally visible effect already gates on the shared `committed`
  atomic watermark, which the driver advances. The hot path does not need a
  synchronous reply from consensus — it needs the watermark to advance quickly
  and continuously.

## Target

Replicated committed throughput within a small multiple (aim ~2-4x) of the
single-node pipelined baseline — i.e. hundreds of K/s at `data`, approaching the
single-node ceiling at `page-cache` — while **every safety invariant in the
consensus and torture suites continues to pass**. The torture/cluster suites
(`crates/consensus/tests/`) are the gate at every phase; a throughput change
that regresses a safety test is rejected, not merged.

## Principles

- **Consensus off the hot path.** The matching thread does recv -> dedupe ->
  match -> journal(hand-off) and nothing else. Proposals leave over a lock-free
  queue; the commit watermark arrives as an atomic. The driver and all
  replication I/O live on their own thread(s).
- **Data plane vs control plane.** Per-order work is a batched, pipelined log
  ship. Elections, membership, and failover are rare and may stay as they are.
  We are speeding up the data plane only.
- **Safety model is frozen.** No change to what "committed" means or to the
  failure model. Durability *level* (fsync vs page-cache) stays a deployment
  knob, not something these changes weaken silently.
- **Measure every step.** Each phase has a before/after number from the same
  bench and a torture-suite pass. No phase lands on vibes.

## Phases

### A0 — Baseline and instrumentation

- Capture the current `raft_quorum` committed-throughput numbers on this
  machine (all sync levels) as the regression baseline.
- Add lightweight per-phase counters to the driver so we can attribute time:
  proposals drained/poll, entries appended/poll, max in-flight, commit-index
  advance/poll, shed messages. (Reuse the existing `shed_messages` pattern.)
- Confirm `cargo test --workspace` and the consensus torture/cluster suites are
  green before touching anything.

Exit: a recorded baseline table + green suites.

### A1 — Move the consensus driver off the matching thread (the big win)

The matching loop stays a synchronous poll loop (single writer, pinnable core).
The driver moves to its own dedicated thread with its own current-thread
runtime. They communicate only through:

- `proposals`: matching -> driver (already a bounded `SyncSender`; keep it, or
  swap for an SPSC ring if it shows up in profiles).
- `committed` / `failed`: driver -> matching (already shared atomics).
- committed entries for a follower to apply: driver -> matching over a bounded
  ring, replacing the `Vec<CommittedEntry>` currently returned from
  `driver.poll()`.
- a `DriverShared` snapshot struct (atomics: `term`, `leader_id`,
  `commit_index`, `role`/`leader_ready`, installed-snapshot index, read
  confirmations) the driver publishes each poll and the matching loop reads,
  replacing today's direct `driver.*()` method calls from the loop.

Concretely this means reworking `run_replicated` in `main.rs` so the matching
loop no longer `.await`s the driver, and giving `ReplicaDriver` a `run()` that
spins its own poll loop on its thread. Role transitions (open leader / follower
engine, swap engine, set epoch) stay on the matching thread, driven by the
`DriverShared` atomics.

Measure after A1 in isolation: this alone should move the needle most, because
it removes the cooperative-scheduling serialization that pins pipeline depth
to ~1.

Risks: the driver thread and the WAL writer thread now run truly concurrently;
re-verify the `storage.append` / hard-state ordering holds under real
parallelism (torture suite covers the crash boundaries). Role-change races
(leader/follower engine swap vs. in-flight committed entries) need care — the
`DriverShared` publish order must make "stepped down" observable before stale
committed entries are applied.

Exit: throughput up materially; torture + cluster suites green.

### A2 — Deepen and smooth the pipeline

With the driver free-running, make it actually keep many batches in flight:

- Drain all queued proposals into one `ready()` cycle (already done) and make
  sure `max_inflight_msgs` / `max_size_per_msg` in the Raft config are large
  enough not to stall the leader's append stream after a few hundred entries.
- Advance and publish the commit watermark continuously as follower acks
  arrive, releasing each venue's ack as the watermark passes its sequence —
  never stalling ingest on a batch boundary.
- Keep the leader's local append and the follower-ack handling from
  serializing against each other inside a single poll.

Measure: in-flight depth counter from A0 should climb from ~1 to the configured
ceiling; throughput should approach the transport's ceiling.

Exit: pipeline-depth counter saturates; throughput gain recorded.

### A3 — Transport abstraction + `aeron-rs` behind a trait

- Extract a `ReplTransport` trait: unidirectional, framed, per-peer send +
  a local receive stream. The current TCP implementation becomes
  `TcpTransport` and stays the default and the test/fallback path. This is a
  pure refactor with the suites green.
- Add an `AeronTransport` behind a cargo feature. Aeron's model is a clean fit:
  the existing peer plane is already **unidirectional** (one reconnecting
  dialer per peer), which maps directly to one Aeron `Publication` per outbound
  link and one `Subscription` per inbound link. Raft messages ride as fragments
  on those streams; Aeron handles reliability (NAK retransmit), flow control,
  batching, and zero-copy via mmap.
- Operational note: `aeron-rs` is a *client*; it requires an Aeron **media
  driver** process per host (C `aeronmd`). The dev/test harness must launch one
  (embedded or sidecar) and the deployment docs must add it. Treat `aeron-rs`
  maturity as a real risk — hence the trait and the TCP fallback: we A/B the two
  on the same bench and keep TCP if Aeron does not clearly win or is not stable
  enough.

Measure: TCP vs Aeron on the same bench, same workload, loopback and (if
possible) two hosts.

Exit: Aeron transport passes the cluster/torture suites and beats TCP, or we
keep TCP and document why.

### A4 — Durability as a deliberate cluster knob

- With independent failure domains, default the cluster to `page-cache` and let
  N-way redundancy carry durability, per the Aeron trade already documented in
  `replication.md`. Note from the numbers: this is the *last* ~1.3x, applied
  only after A1-A3, not a substitute for them.
- Keep consensus hard state (`term`/`vote`/`commit`) always fully forced
  regardless of level — elections never rest on the page cache. (Already true;
  re-verify after the thread split.)

Exit: documented default + the failure-mode table in `replication.md` still
accurate.

### A5 — Re-validate and refresh the numbers

- Full torture + cluster run, including the crash-at-each-lifecycle-boundary
  and partition cases, after the final transport/threading shape.
- Re-run the `raft_quorum` bench and refresh the `README.md` throughput table
  and the `replication.md` tradeoffs section with honest numbers.

Exit: README/replication docs match reality; all suites green.

## Non-goals (explicitly deferred)

- Dropping consensus. We still need leader election / membership to prevent
  split-brain (two primaries both acking = double-fills).
- Option B (explicit sequencer + primary/backup with consensus demoted to a
  control-plane lease). Revisit only if A1-A4 do not reach the target.
- Sharding by market across engine instances (that is the separate
  "scaling past one core" track in `TODO.md`).

## Open questions

- Does `aeron-rs` carry its weight over a well-tuned TCP plane once A1/A2 remove
  the cooperative-scheduling bottleneck? A1 may close most of the gap on its
  own; A3 is where we find out if the transport was ever the binding
  constraint or just the second one.
- current-thread vs a small multi-thread runtime for the driver side once it is
  on its own thread — measure, do not assume.
