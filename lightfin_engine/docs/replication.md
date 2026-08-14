# Replication and automatic failover

Lightfin provides high availability through a three-node Raft cluster. This
document describes its safety guarantees, replication model, failover
behavior, and deployment requirements.

## Guarantees

High availability is an engine guarantee rather than a deployment suggestion:

> Whenever a venue has received `Committed`, that command survives every
> permitted single-node failure, partition, election, and restart — and no
> externally visible effect ever comes from an uncommitted record.

The design provides RPO = 0 for acknowledged commands under any single-node
failure. Expected RTO is in the low single-digit seconds and consists of the
election, term barrier, gateway rediscovery, and feed resnapshot.

## Architecture

Three full Lightfin replicas on separate failure domains form one
single-leader replicated state machine using Raft. Lightfin is unusually well
suited: each command is already one complete deterministic WAL transition, so
the Raft log entry _is_ the existing WAL record in a consensus envelope, and
followers never re-match — they persist and apply recorded decisions.

Commitment has the following meaning throughout the engine:

> A command is **committed** only once its record is durable on a quorum
> (leader fsync + at least one follower fsync) — not merely fsynced locally.
> Every external effect (acknowledgement, market-data event, private effect,
> committed read) gates on the commit index.

The cluster uses the following components and policies:

- **Consensus core: `raft-rs` (tikv).** It is a pure, I/O-free state machine
  driven by `tick()` / `step()` / `ready()` / `advance()` — exactly the shape
  of the existing synchronous polling loop. Storage, transport, fsync
  ordering, and snapshotting stay in Lightfin, where the correctness actually
  lives. `crates/consensus` drives a `RawNode` over `WalStorage` from the
  synchronous loop. `protoc` is required at build time for the Raft prost
  codec.
- **Static membership: exactly three voters.** No automatic reconfiguration
  or learner catch-up mode is supported. Replacing a voter is a manual
  operational procedure.
- **Leader keeps speculative apply.** The leader appends proposals, applies
  them to memory immediately so the next command plans against current state,
  and releases acks/events as the commit index advances. On leadership loss,
  the uncommitted speculative suffix is discarded by rebuilding engine state
  from the committed snapshot/log prefix — never by rolling memory backward.
  This matches the existing poison/fail-stop philosophy.
- **Replica transport: TCP.** Persistent connections between the three nodes,
  length-prefixed frames carrying Raft messages. UDP remains for the venue
  planes only. The in-flight replication window is bounded with a cap-and-shed
  policy, and framed reads are serialized.
- **Followers redirect, not proxy.** The wire protocol uses
  `NotLeader { term, leader }`. The gateway retries with the
  same `(venue_id, sequence)`, and dedupe makes retry-after-failover return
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
- **Durable consensus state.** Raft HardState is persisted alongside the WAL,
  `Wal::install_snapshot` installs consensus snapshots, and the checkpoint
  barrier prevents snapshots beyond the commit index. Snapshots record the
  last included index and term as well as membership.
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
| durable   | Forced to local storage per the WAL sync level (per node)       |
| committed | Durable on a quorum; may become externally visible              |
| applied   | Reflected in a node's engine state (leader: at propose time)    |
| published | Ack sent; market-data and private effects emitted, in WAL order |

Single-instance mode is the degenerate case: committed == locally durable.
The same commitment gates are used in both modes.

### Sync levels weaken "durable", and therefore "committed"

"Durable" above means whatever the WAL's configured sync level forces (see
`docs/engine.md`; default `data` = fsync). Running a cluster at a weaker
level is the Aeron Cluster trade: at `page-cache`, quorum commitment means
"in the OS page cache on a majority", and the group-commit boundary stops
costing an fsync on every node.

What survives depends on the failure, not on luck:

- **Any number of process crashes: safe.** The page cache is kernel-owned,
  so a crashed node recovers everything it acknowledged.
- **Power loss / kernel panic on a minority, with the leader healthy:
  safe.** The recovering node's forgotten tail is re-replicated from the
  leader's log.
- **Power loss on a node combined with leader failure: can lose committed
  records.** Raft's safety proof assumes acked entries persist; a node that
  forgets its acknowledged tail may then vote for a candidate whose log
  lacks entries the old quorum committed. This is the scenario `data` buys
  immunity from, per node.

So the honest positioning: sync levels below `data` change RPO = 0 from
"any power event" to "any minority of simultaneous power events while a
leader survives" - reasonable when the three replicas are on separate
failure domains with independent power, which is the deployment shape this
design assumes anyway. Consensus hard state (term/vote/commit) is always
fully forced regardless of the level, so elections themselves never rest on
the page cache.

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

## Replication and storage

The WAL is the Raft storage layer. Segments begin with a magic/version header
and contain term-tagged entries in the form
`[len][index][term][crc][payload]`. The WAL supports suffix truncation through
`truncate_from(index)` so a follower can discard entries that conflict with a
new leader's log.

Raft HardState `(term, vote, commit)` is stored durably. Snapshot metadata
records the last included index and term together with cluster membership.
Checkpoints and snapshots are created only at or below the commit index. A
checkpoint that requires `applied_index == commit_index` is deferred while the
leader is busy; reclamation waits, but correctness does not.

Replicas communicate over persistent TCP connections using length-prefixed
Raft messages and a bounded in-flight window. The leader writes a batch to its
WAL while streaming it to followers. Followers group-fsync received entries
and acknowledge their highest durable index. Once a quorum has persisted an
entry, Raft advances the commit index and `commit_sequence()` allows its
effects to become visible. Followers apply committed records through the same
`EngineState::apply` path used by the leader.

## Elections and failover

Randomized election timeouts are driven by the server polling loop. Pre-vote
reduces disruptive term changes, and `check_quorum` makes a leader step down
when it is partitioned into a minority. `bootstrap_campaign` is an optional,
one-shot accelerator for the first election of a new cluster; it has no role
in later failovers.

A newly elected leader does not serve commands until it commits a no-op entry
in its current term. The server loop then opens the leader engine. When a
leader is deposed, the server rebuilds a follower engine from the committed
prefix, which discards any speculative suffix that could not be committed.

A follower responds to commands with `NotLeader { term, leader }`, where
`leader` is the current leader's command-plane address. Gateways follow this
redirect and rotate through configured nodes on timeout. Peer configuration
uses `id=replication_addr@command_addr`, allowing a Raft node id to resolve to
the corresponding redirect target.

Health responses expose `is_leader`, `term`, and `leader_id` in addition to
the replication indexes and readiness state. The feed `stream_epoch` is the
Raft term. When leadership changes, the new leader sets both feeds to the new
term and restarts their packet sequences, causing consumers to resnapshot
before resuming.

Committed balance reads use Raft ReadIndex. A read remains queued until a
quorum round trip confirms that the node is still the leader, preventing a
deposed or partitioned leader from answering with stale state.

## Snapshot transfer and replica rejoin

When a follower falls behind the leader's compacted log, Raft transfers the
leader's snapshot before streaming the remaining WAL suffix. The receiver
installs it with `Wal::install_snapshot`, resets its WAL to the snapshot
boundary, and discards superseded segments. It then rebuilds its engine from
the CRC-verified snapshot payload and resumes applying committed suffix
entries. The consensus driver exposes a completed installation through
`take_installed_snapshot`, which prompts the server loop to rebuild the
follower engine.

Cluster membership remains static during this process. All members are
voters; learner nodes and automatic membership changes are not supported.

## Failure testing

The automated consensus and transport suites cover:

- Leader isolation, follower isolation, and full-mesh partition loss using
  bidirectional cuts on the TCP replication plane.
- Process pause and resume, including a paused leader that returns after its
  peers have elected a replacement. On resume, stale proposals are drained and
  state is rebuilt from the committed prefix.
- Disk stalls and `ENOSPC` on leaders and followers. A deterministic WAL fault
  controller blocks immediately before `fsync` or returns `ENOSPC`, ensuring
  commitment watermarks and acknowledgements remain closed. A healthy pair
  retains quorum when the failed node is a follower.
- Crashes at each record lifecycle boundary — proposed, durable, committed,
  applied, and published — both on a single node and during rolling failures.
- The defining invariant: every acknowledged command survives each permitted
  single failure, while an uncommitted command produces neither an
  acknowledgement nor a private feed event and is discarded on demotion.

## Deployment with systemd

Three machines, independent local NVMe. Each host runs one Lightfin process
under a `Restart=always` systemd unit — its whole job is to keep the process
alive with backoff. It is told its own id and replication bind, and every
peer as `--peer id=replication_addr@command_addr` — the command address is
what a `NotLeader` redirect points a venue at. One node may carry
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

## Tradeoffs

- Commit latency rises from one local group fsync to a LAN round trip plus
  the fastest follower's fsync. That is the price of RPO = 0 with safe
  automatic failover; there is no honest way around it.
- A partitioned minority (including a live old leader) refuses service:
  availability is sacrificed on the minority side to keep the one-failure
  safety model.
