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
election, term barrier, gateway rediscovery, and feed recovery.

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
- **Three voters with operator-initiated replacement.** A replacement starts
  as a non-voting learner with a fresh Raft ID. Raft promotes it after
  catch-up and removes the retired voter through joint consensus.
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
- **Feed epochs use the Raft term.** A new leader starts a new epoch.
  Consumers recover from their durable cursor. The term is monotonic and durable.
- **Group commit survives.** The leader writes a batch and streams it to
  followers in parallel; followers group-fsync and ack their highest durable
  index; the commit index advances in batches. Commit latency becomes roughly
  max(local fsync, RTT + fastest follower fsync); throughput is preserved by
  pipelining.
- **Durable consensus state.** Raft HardState is persisted alongside the WAL,
  `Wal::install_snapshot` installs consensus snapshots, and the checkpoint
  barrier prevents snapshots beyond the commit index. Snapshots record the
  last included index and term as well as membership.
- **Supervision: systemd per host.** Each voter keeps its ID and WAL on its
  assigned host's local NVMe. systemd restarts the local process with a rate
  limit, and Raft elects the leader. Venues discover the leader through
  `NotLeader` and health responses.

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

The UDP health response reports engine and WAL health, `is_leader`, `term`,
`leader_id`, and the applied, committed, and durable WAL watermarks.
`ready` describes local engine health on both followers and leaders. The
server sets `is_leader` when it starts serving after Raft's `leader_ready`
gate. Use both fields to identify a healthy serving leader.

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

For loss of all voters, use the [cluster recovery runbook](cluster-recovery.md)
to retain a checkpoint and its committed suffix and seed an isolated cluster.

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
term and restarts their packet sequences. Consumers rejoin the live stream
after replaying from their durable cursor. [Feed recovery contract](protocol.md#public-market-data-exhaust)

## Snapshot transfer and replica rejoin

When a follower falls behind the leader's compacted log, Raft transfers the
leader's snapshot before streaming the remaining WAL suffix. The receiver
installs it with `Wal::install_snapshot`, resets its WAL to the snapshot
boundary, and discards superseded segments. It then rebuilds its engine from
the CRC-verified snapshot payload and resumes applying committed suffix
entries. The consensus driver exposes a completed installation through
`take_installed_snapshot`, which prompts the server loop to rebuild the
follower engine.

An existing voter with intact storage keeps its ID when restarting. If its
storage is lost, replace the voter using the procedure below. An empty
replacement starts with no voting membership and receives it in a
checkpoint. Membership changes occupy WAL indexes and advance the engine's
applied index without changing orders or balances. The engine checkpoints
membership and market state at the same index. On restart, Raft loads that
membership and reapplies committed membership entries from the WAL suffix.
Membership support changes the Raft peer protocol and the on-disk checkpoint
format. Use matching builds and checkpoints across the cluster.

### Replace a voter with lost storage

1. Confirm the two surviving voters can form a quorum. Stop and fence the
   retired process and its Raft endpoint. Keep its ID retired permanently.
   Pause venue ingress for the operation. A leader configured for replacement
   keeps its command plane closed until the new voting configuration commits.
2. Allocate a never-used Raft ID and an empty data directory for the
   replacement. Use the same Lightfin build and venue configuration on the
   replacement and both survivors. On all three, add
   `--replace-voter RETIRING:JOINING` and configure the addresses of all three
   original voters and the joining node, using `--peer` for the three remote
   IDs. For example, to replace voter 3 with voter 4, pass
   `--replace-voter 3:4` to nodes 1, 2, and 4. Keep periodic checkpoints
   enabled so the leader can publish a checkpoint that includes the learner.
3. Restart the surviving voters one at a time with their existing IDs and
   data directories, then start the replacement with its new ID and empty
   directory. Raft commits the learner addition with the original quorum and
   sends a checkpoint and any remaining WAL entries. Once the learner has
   persisted through the leader's log head, the leader proposes a joint
   configuration with both old and new quorums, followed by the final
   three-voter configuration. If a participating process restarts during
   replacement, keep the same flags, node ID, and data directory so it can
   recover the committed membership and continue.
4. Check the `committed Raft membership` log on each survivor for the final
   voter IDs with empty learner and outgoing voter sets. On the replacement,
   check those logs or verify it installed a checkpoint and applied through
   the serving leader's commit sample. Run the cluster health check against
   the new three endpoints. Update the venue gateway and operations
   configuration, then resume ingress.
5. On a subsequent rolling restart, remove `--replace-voter` and the retired
   peer from each node's startup arguments. Confirm cluster health after
   each restart.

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

Assign each voter a unique ID, a data directory, and a private IPv4 address. Allow TCP
7001 between voters and UDP 9000 between voters and from trusted gateways
and health clients. Configure gateways with all three UDP addresses so
they can follow `NotLeader` redirects and rediscover leadership on timeout.

On each host, configure its local NVMe filesystem to mount at
`/var/lib/lightfin`, for example in `/etc/fstab` by filesystem UUID. Keep each
voter on its own existing filesystem across upgrades. The units require
this path to be a mount point before starting. Use the same venue config,
including [gateway grants](protocol.md#gateway-permissions), on all three
hosts. Use a matching copy of `/etc/lightfin/cluster.env` with the three real
addresses substituted for these examples.

```sh
LIGHTFIN_NODE_1_IP=192.0.2.11
LIGHTFIN_NODE_2_IP=192.0.2.12
LIGHTFIN_NODE_3_IP=192.0.2.13
```

Build `lightfin` with `cargo build --locked --release -p lightfin-server`
from `lightfin_engine/` on a compatible Linux build host with `protoc`.
On each voter, create the system account if needed and check the mount
before assigning ownership. Stage the built binary, venue TOML, and
`cluster.env` alongside the checkout for the following install commands.

```sh
getent passwd lightfin >/dev/null || sudo useradd --system --user-group --no-create-home lightfin
mountpoint -q /var/lib/lightfin && sudo chown lightfin:lightfin /var/lib/lightfin
```

Continue after the mount and ownership check succeeds. Run from
`lightfin_engine/` on the assigned host, setting `node` to its voter ID.
Install exactly one of the three files as `lightfin.service`.

```sh
node=1
sudo install -d -m 0755 /etc/lightfin
sudo install -m 0644 ./cluster.env /etc/lightfin/cluster.env
sudo install -m 0644 ./venue.toml /etc/lightfin/venue.toml
sudo install -m 0755 ./lightfin /usr/local/bin/lightfin
sudo install -m 0644 "deploy/systemd/lightfin-node${node}.service" /etc/systemd/system/lightfin.service
sudo systemd-analyze verify /etc/systemd/system/lightfin.service
sudo systemctl daemon-reload
sudo systemctl enable --now lightfin.service
```

Raft elects a leader once a quorum is online. Each unit uses `--sync-level data`
and retries process exits after two seconds. A sixth start within 60 seconds
is denied and systemd reports the failure. Use `systemctl status lightfin`
and `journalctl -u lightfin -n 100` to diagnose it. After addressing the cause,
run `sudo systemctl reset-failed lightfin` and `sudo systemctl start lightfin`.
See [systemd unit start limits](https://www.freedesktop.org/software/systemd/man/252/systemd.unit.html#StartLimitIntervalSec=interval).

### Check cluster health

On a machine with UDP access to all three voters, build the read-only probe
from the repository root. Load the same `cluster.env` used by the voters and
query each endpoint individually.

```sh
(cd sdk/go && go build -o ../../lightfin-health ./cmd/lightfin-health)
. ./cluster.env
./lightfin-health "${LIGHTFIN_NODE_1_IP}:9000"
./lightfin-health "${LIGHTFIN_NODE_2_IP}:9000"
./lightfin-health "${LIGHTFIN_NODE_3_IP}:9000"
```

Wait for three responses with `ready=true`, `poisoned=false`, and agreement
on the same term and nonzero `leader_id`. Exactly one host must report
`is_leader=true` and its voter ID must match `leader_id`. Sample the serving
leader's `committed_through` first, then check that all three voters report
both `applied_through` and `committed_through` at or beyond that sample. This
gives catch-up a fixed target while writes continue. Repeat the checks if the
term or leader changes during the sample.

### Rolling upgrade

1. Confirm the current and new binaries can replicate together and read the
   existing WAL and snapshots. Keep the current binary available and run the
   cluster health check before the first restart.
2. Upgrade one host at a time. Choose a follower among the remaining hosts
   whenever possible. Restarting the serving leader triggers an election and
   command processing pauses until the new leader commits its term barrier.
   Stage `lightfin.new` on the selected host and replace the binary atomically.

   ```sh
   sudo install -m 0755 ./lightfin.new /usr/local/bin/lightfin.next &&
     sudo mv -f /usr/local/bin/lightfin.next /usr/local/bin/lightfin &&
   sudo systemctl restart lightfin.service
   ```

3. Check `systemctl is-active lightfin.service` on that host, then repeat the
   cluster health check, including the fresh commit sample and the serving
   leader check. Proceed to the next host only once the restarted voter has
   rejoined and all three pass. Repeat until all three have been upgraded.
4. If any check fails, stop the rollout with the other two voters running.
   Inspect the restarted voter's journal and restore the previous binary on
   that host if it can read the WAL and snapshots written by the new version.
   Repeat the same health check before continuing.

## Tradeoffs

- Commit latency rises from one local group fsync to a LAN round trip plus
  the fastest follower's fsync. That is the price of RPO = 0 with safe
  automatic failover; there is no honest way around it.
- A partitioned minority (including a live old leader) refuses service:
  availability is sacrificed on the minority side to keep the one-failure
  safety model.
