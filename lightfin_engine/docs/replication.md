# Replication and automatic failover

Working plan. Phases are ordered; each lands green and committable on its own.
Checkboxes track progress.

## Goal

Make high availability an engine guarantee instead of a deployment suggestion:

> Whenever a client has received `Committed`, that command survives every
> permitted single-node failure, partition, election, and restart — and no
> externally visible effect ever comes from an uncommitted record.

Targets: RPO = 0 for acknowledged commands under any single failure; RTO in
low single-digit seconds (election + term barrier + gateway rediscovery +
feed resnapshot).

## Architecture decision

Three full Lightfin replicas on separate failure domains form one
single-leader replicated state machine using Raft. Lightfin is unusually well
suited: each command is already one complete deterministic WAL transition, so
the Raft log entry _is_ the existing WAL record in a consensus envelope, and
followers never re-match — they persist and apply recorded decisions.

The crucial semantic change:

> A command is **committed** only once its record is durable on a quorum
> (leader fsync + at least one follower fsync) — not merely fsynced locally.
> Every external effect (acknowledgement, market-data event, private effect,
> committed read) gates on the commit index.

Decisions, with rationale:

- **Consensus core: `raft-rs` (tikv).** It is a pure, I/O-free state machine
  driven by `tick()` / `step()` / `ready()` / `advance()` — exactly the shape
  of the existing synchronous polling loop. Storage, transport, fsync
  ordering, and snapshotting stay in Lightfin, where the correctness actually
  lives. OpenRaft rejected: async-centric and owns too much of the
  storage/commit lifecycle. Hand-rolled election rejected: indefensible risk
  for a venue core. Gate: a short spike implementing `raft::Storage` over the
  WAL (phase 2); OpenRaft is the fallback if that fights us.
- **Static membership: exactly three voters.** No automatic reconfiguration
  initially; learner-based membership change is a later, separate project.
- **Leader keeps speculative apply.** The leader appends proposals, applies
  them to memory immediately so the next command plans against current state,
  and releases acks/events as the commit index advances. On leadership loss,
  the uncommitted speculative suffix is discarded by rebuilding engine state
  from the committed snapshot/log prefix — never by rolling memory backward.
  This matches the existing poison/fail-stop philosophy.
- **Replica transport: TCP.** Persistent connections between the three nodes,
  length-prefixed frames carrying Raft messages. UDP remains for the client
  planes only. In-flight replication window is bounded (cap + shed); never
  race framed reads inside `select!`.
- **Followers redirect, not proxy.** The wire protocol gains
  `NotLeader { term, leader_addr }`. The gateway already retries with the
  same `(client_id, sequence)`, and dedupe makes retry-after-failover return
  the original durable outcome, so redirection is clean and latency honest.
- **Feed epochs come from the Raft term**, not wall clock. A new leader means
  a new epoch; consumers resnapshot and resume. Term is monotonic and durable.
- **Committed reads.** `committed_balance` / snapshots are leader-only and
  confirmed via ReadIndex, so a deposed-but-alive leader cannot serve stale
  state. These are cold paths; the confirmation round trip is acceptable.
- **Group commit survives.** The leader writes a batch and streams it to
  followers in parallel; followers group-fsync and ack their highest durable
  index; the commit index advances in batches. Commit latency becomes roughly
  max(local fsync, RTT + fastest follower fsync); throughput is preserved by
  pipelining.
- **Reused primitives.** The durable leader-term file grows into Raft
  HardState; `Wal::install_snapshot` becomes consensus snapshot install; the
  checkpoint barrier keeps its role. Snapshots additionally record last
  included (index, term) and membership.
- **Supervision: systemd per host, not a scheduler.** Membership is static —
  three voters whose ids are bound to their WAL on a named host's local NVMe —
  so there is nothing for a scheduler to place or reschedule: a node cannot
  move off the disk its state lives on. Each host runs one `Restart=always`
  systemd unit with backoff; that covers crash restarts, static ports, and
  host-pinned storage with far less operational surface than a scheduler that
  runs its own consensus alongside this one. The supervisor never chooses the
  leader — consensus does — and leader discovery is in-protocol (`NotLeader` +
  health), so there is no Consul or service-registry dependency. Rolling
  upgrades restart one node at a time, waiting for the next node's health and
  `leader_ready` between steps. A fleet already standardized on Nomad/k8s can
  run the same three units under it, but nothing here needs one.

### Record lifecycle vocabulary

| Stage     | Meaning                                                         |
| --------- | --------------------------------------------------------------- |
| proposed  | Appended to the local WAL queue; applied to leader memory       |
| durable   | fsynced locally (per node)                                      |
| committed | Durable on a quorum; may become externally visible              |
| applied   | Reflected in a node's engine state (leader: at propose time)    |
| published | Ack sent; market-data and private effects emitted, in WAL order |

Single-instance mode is the degenerate case: committed == locally durable.
That equivalence is the phase 1 refactor and keeps the crash suite meaningful
throughout.

### Ready to serve commands

```
role == leader
and quorum_active
and applied_index == commit_index
and current-term no-op barrier committed
and WAL healthy
and engine not poisoned
```

Health/status additionally reports: node_id, cluster_id, role, term,
leader_id, last_log_index, commit_index, applied_index, per-peer replication
lag.

## Delivery phases

### Phase 1 — commit-gate refactor (no behavior change)

Rename and re-point every external-visibility gate from "locally durable" to
"committed", with committed == locally durable in single-instance mode.

- [x] Engine: `commit_sequence()` as the external gate; `durable_sequence()`
      remains the local-fsync metric (equal in local mode).
- [x] `Commit::confirm` awaits _commitment_; `CommitWatermark` wraps the WAL
      durable watermark so quorum mode later swaps internals, not call sites.
- [x] Reads: `durable_balance`/snapshot gates become committed-read gates
      (`committed_read_sequence`, `CommittedBalance`).
- [x] Health: `committed_through` added; `ready` gates on committed ≥ applied.
- [x] Transport: ack + feed publication gate on `commit_sequence()`.
- [x] Docs updated; full test suite green with unchanged semantics.

### Phase 2 — WAL as Raft storage

- [x] Segment format: header (magic, version) + term-tagged entries
      `[len][index][term][crc][payload]`. Breaking format change, no
      migration (pre-alpha).
- [x] Suffix truncation: `truncate_from(index)` for leader-change conflicts —
      the one operation the append-only WAL never needed.
- [x] HardState `(term, vote, commit)` durably stored, replacing
      `leader-term.bin`; snapshot metadata gains last included (index, term)
      and membership.
- [x] Spike: implement `raft::Storage` (`initial_state`, `entries`, `term`,
      `first_index`, `last_index`, `snapshot`) over the WAL. Decision gate:
      raft-rs confirmed or fall back to OpenRaft. **Outcome: raft-rs
      confirmed** - `crates/consensus` drives a RawNode over `WalStorage`
      from a synchronous loop; note `protoc` is now a build prerequisite.

### Phase 3 — replication live, elections off

- [x] TCP replication plane: persistent peer connections, length-prefixed
      Raft messages, bounded in-flight window.
- [x] Quorum commit drives `commit_sequence()`; follower append + group fsync + ack; leader advances commit index in batches.
- [x] Forced-leader configuration (elections disabled); manual failover by
      restarting with a promoted config.
- [x] Checkpoint/snapshot only at or below the commit index (quiesced:
      applied == commit; a busy leader defers reclamation, never correctness).
- [x] Follower applies committed records through the same
      `EngineState::apply`.

### Phase 4 — automatic failover

- [x] Elections on: real randomized election timeouts ticked from the poll
      loop, pre-vote enabled, and `check_quorum` so a leader partitioned into a
      minority steps down. `bootstrap_campaign` is a one-shot accelerator for a
      fresh cluster's first election and has no bearing on failover. The
      forced-leader wiring and its manual-promotion test become automatic
      failover.
- [x] New-term no-op barrier before `ready` (a node serves only once
      `leader_ready` - its term barrier committed); the server loop follows the
      consensus role, opening a leader engine on promotion and rebuilding a
      follower engine from the committed prefix when deposed, discarding the
      speculative suffix it can no longer commit.
- [x] Wire protocol: `NotLeader { term, leader }` carrying the leader's
      command-plane address; extended health (`is_leader`, `term`,
      `leader_id`); the gateway follows redirects and rotates on timeout. Peers
      are configured as `id=replication_addr@command_addr` so the leader id
      maps to a redirect target.
- [x] `stream_epoch` = Raft term: a new leader retunes both feeds to its term
      and restarts their packet sequences, so consumers resnapshot and resume.
- [x] ReadIndex-confirmed committed reads: a balance read is queued and served
      only after a quorum round trip confirms this node still leads, so a
      deposed or partitioned leader never answers stale.

### Phase 5 — snapshot transfer and rejoin

- [x] Lagging/rebuilt replica: snapshot install (`Wal::install_snapshot`) +
      WAL suffix stream. When a follower falls behind the leader's compacted
      log, raft ships the leader's snapshot; the receiver resets its WAL to the
      snapshot boundary (discarding every superseded segment), rebuilds its
      engine from the CRC-verified snapshot payload, and resumes applying the
      streamed suffix. The driver surfaces the install through
      `take_installed_snapshot`; the server loop rebuilds the follower engine.
- [ ] Learner (non-voting) catch-up mode; membership change stays manual.

### Phase 6 — torture testing

- [x] Partition matrix (leader isolated, follower isolated, full mesh loss),
      driven through bidirectional peer cuts on the real TCP replication plane.
- [x] Process pause (SIGSTOP) and resume — the deposed-leader case; the test
      stops polling the leader while its peers elect, then verifies resume
      drains stale proposals and rebuilds from the committed prefix.
- [x] Disk stall and disk-full on each role. A deterministic WAL fault
      controller blocks immediately before `fsync` or returns `ENOSPC`;
      watermarks and acknowledgements remain closed, and a healthy pair keeps
      quorum when the failed role is a follower.
- [x] Crash matrix at every stage boundary (proposed/durable/committed/
      applied/published), single-node and rolling.
- [x] The defining invariant test, automated: acknowledged ⇒ survives every
      permitted single failure; uncommitted ⇒ never externally visible. The
      consensus suite exercises recovery and retries; the transport suite
      independently proves an applied-but-uncommitted record emits neither an
      acknowledgement nor a private feed event and is dropped on demotion.

## Deployment sketch (systemd)

Three machines, independent local NVMe. Each host runs one Lightfin process
under a `Restart=always` systemd unit — its whole job is to keep the process
alive with backoff. It is told its own id and replication bind, and every
peer as `--peer id=replication_addr@command_addr` — the command address is
what a `NotLeader` redirect points a client at. One node may carry
`--force-leader` as a `bootstrap_campaign` hint so a fresh cluster elects
promptly; it is not required and does not affect failover.

```
# node 1 (analogous units on nodes 2 and 3, with matching --peer lists)
lightfin --node-id 1 --repl-bind N1:7001 --bind N1:9000 \
         --data-dir /var/lib/lightfin \
         --peer 2=N2:7001@N2:9000 --peer 3=N3:7001@N3:9000 --force-leader
```

```ini
# /etc/systemd/system/lightfin.service
[Service]
ExecStart=/usr/local/bin/lightfin --node-id 1 --repl-bind N1:7001 --bind N1:9000 \
  --data-dir /var/lib/lightfin \
  --peer 2=N2:7001@N2:9000 --peer 3=N3:7001@N3:9000 --force-leader
Restart=always
RestartSec=1
# Bound crash-loop restarts so a genuinely poisoned node fails loudly.
StartLimitIntervalSec=60
StartLimitBurst=5
[Install]
WantedBy=multi-user.target
```

The unit never chooses the leader — consensus does. Discovery is in-protocol
(`NotLeader` plus health), so there is no Consul or service-registry
dependency: a gateway is configured with all three command addresses, sends
to any, and is redirected to the current leader. A rolling upgrade restarts
one node at a time, waiting for the next node's health and `leader_ready`
between steps so quorum is never lost. `protoc` is a build prerequisite (the
raft prost codec). A fleet already on Nomad/k8s can run these same three units
under it, treating each as pinned to its host and volume — but nothing here
requires a scheduler.

## Costs accepted

- Commit latency rises from one local group fsync to a LAN round trip plus
  the fastest follower's fsync. That is the price of RPO = 0 with safe
  automatic failover; there is no honest way around it.
- A partitioned minority (including a live old leader) refuses service:
  availability is sacrificed on the minority side to keep the one-failure
  safety model.
