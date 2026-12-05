# Engine design

This document fixes the implemented durability boundary for the
single-instance engine.

## The state machine

One command produces exactly one durable record. The engine:

1. **Deduplicates.** A `(venue, sequence)` command id already in the retained
   window replays its recorded outcome without matching again.
2. **Validates and plans.** Check tick, lot, collar and minimum size.
   Size a hold at the order's worst-case cost for spot. Then
   `OrderBook::preview_fills` computes the exact maker traversal.
3. **Journals.** One record carries every fill and each maker's exact
   remainder, the resting remainder, the disposition, and any spot
   ledger effects.
4. **Applies.** `EngineState::apply` mutates books, balances, and the command
   log together.
5. **Acknowledges** - only after the record is durable per the configured
   [sync level](#sync-levels-what-the-durability-boundary-forces); by
   default, fsynced.

Steps 2 and 4 are separate on purpose. Planning is pure; applying is the only
mutation. Recovery skips step 1-3 and calls step 4 with the decoded record.
**There is exactly one function that changes state.**

### Why not just match twice?

Because replay would then have to reproduce price discovery bit-for-bit
against a book rebuilt from a snapshot. Recording the plan and replaying *that*
means recovery never reruns matching: it applies a fixed list of
`(maker, quantity)` pairs and asserts each maker's resulting remainder equals
what was recorded. A disagreement is a loud corruption error, not silent
divergence.

## Crash consistency

The only durable boundary is the single record append. Therefore:

- **Before the append lands:** none of the transition exists. No hold was
  taken, because the reserve happens in step 4. Nothing to compensate, nothing
  to reclaim.
- **After the append lands:** the entire transition exists, because apply is
  total with respect to a record the engine itself produced.

### In-memory state advances before fsync

`submit` applies the transition immediately so the next command plans against
current state, and returns a durability handle the caller must await before
acking. This is what preserves group commit: many commands can be in flight,
each awaiting its own fsync, while the writer thread never blocks.

If the append itself fails (a full queue), state is untouched and the command
can be retried verbatim. If *applying* fails, the engine poisons itself: the
log and the process disagree, and a restart recovering from the log is the
only safe path.

## Sync levels: what the durability boundary forces

Group commit already keeps `fsync` off the hot path, but it cannot make the
fsync free: sustained committed throughput is bounded by
`max_batch / fsync_latency`, because each flush batch completes only when its
one force-to-storage returns. On a dev Mac, where Rust's
`sync_data`/`sync_all` issue `F_FULLFSYNC` (~5.5 ms), that is
`4096 / 5.5 ms ≈ 745K TPS` - the disk, not the engine, is the ceiling.

`WalTuning::sync` (server flag `--sync-level`) selects what that boundary
forces, modeled on Aeron Archive's `sync.level`:

| Level | Aeron | Boundary forces | Process crash | OS crash / power loss | Boundary cost (dev Mac, measured) |
|---|---|---|---|---|---|
| `page-cache` | 0 | Nothing synchronous; the batch reaches the OS page cache, and on Linux the writer starts (without awaiting) writeback of every 4 MiB written | No loss | Loses the un-flushed acknowledged tail (bounded by the active segment; in practice the last few MiB) | ~0 |
| `barrier` (macOS) | - | Write *ordering* to the device (`F_BARRIERFSYNC`), not the device cache | No loss | Can lose the device cache's tail, but never reorders it: recovery always sees a clean prefix | ~410 µs |
| `data` (default) | 1 | Dirty data pages (`fdatasync`; `F_FULLFSYNC` on macOS) | No loss | No loss | ~5.5 ms |
| `all` | 2 | Data + file metadata (`fsync`) | No loss | No loss | ~5.5 ms |

Two properties hold at every level:

- **Loss is always a clean suffix.** Batches are written and acknowledged in
  sequence order and recovery repairs a torn tail, so a crash at a weak level
  rolls the log back to a consistent earlier state - acknowledged commands
  can vanish, but state can never tear or reorder.
- **Structural boundaries stay forced.** Segment rotation (closed segments
  are what compaction deletes), checkpoints, truncation, snapshot install,
  consensus hard state, and clean shutdown always force to storage,
  regardless of the level. The level only weakens the per-batch
  acknowledgement.

Measured on the same dev Mac (committed-throughput bench, pipelined
rest/fill workload): `data` sustains ~814K committed/s, while `barrier` and
`page-cache` sustain ~2.2-2.4M committed/s - the single-writer ingest
ceiling. The boundary is the entire gap between ingest and committed
throughput on this hardware.

The trade-off is exactly the acknowledgement's meaning. At `data` and above,
an acked command survives power loss. At `page-cache`, an ack means "the OS
has it": any process crash is still safe (the page cache is kernel-owned),
but a kernel panic or power cut forgets the tail - acceptable for a venue
only when something else carries the guarantee, such as a replication quorum
(see `replication.md`) or a tolerance for replaying recent input. `barrier`
is the macOS-specific middle ground, useful for development machines where
`F_FULLFSYNC` dominates every benchmark.

## Settlement

For a buy, capture quote at `trade_price * fill_quantity / SCALE` and credit
base. For a sell, capture base and credit quote. Venue validation requires
`tick_size * lot_size` to be a multiple of the fixed-point scale, so every
fill's quote amount is exact and non-zero: no truncation dust, and no
sub-unit maker remainder can wedge a price level.

Each side's capture and credit are one atomic ledger operation
(`capture_and_credit`), so a deterministic credit-side rejection - a balance
overflow, say - rejects the capture too. Value can never be captured with
nowhere to land.

The planner checks credit headroom for the entire sweep before journaling.
Near the arithmetic limit it checks each affected account's running balance
in settlement order, including repeat makers and self-trades. Funding
commands also check that lifetime deposits, withdrawals and their counts fit
the per-asset totals. Exceeding a limit produces a durable `BalanceOverflow`
rejection with no balance or order changes.

Recovery also checks funding arithmetic. If an older WAL contains a funding
record that already exceeded those limits, recovery stops at that record.

A maker never needs a release: it reserved at its own price and every fill
executes at exactly that price. Only takers can improve, so only takers
release. The release is computed once:

```
release = reserved - captured - retained_for_resting_remainder
```

which uniformly covers price improvement, a cancelled IOC/FOK remainder, and
a self-trade-prevented cancellation.

## Recovery

1. Load the latest snapshot, if any.
2. Verify the venue fingerprint. A mismatch fails closed.
3. Restore market definitions and statuses from the snapshot and bootstrap
   configuration, then rebuild books by inserting open orders in
   `(priority_sequence, order_id)` order.
4. Replay every record after the snapshot through `apply`.
5. Open the WAL writer and, on a fresh directory, write the binding record.

Recovery is one ordered replay pass through the same apply function used by
the live engine.

## Network integration and projections

`lightfin-transport::UdpServer` implements the trusted, sequenced UDP command
plane. It owns the engine so commands cannot bypass durable acknowledgement or
event-publication ordering. The embedding process owns the polling thread,
CPU-affinity and idle policy, socket configuration, shutdown, and any public
REST/WebSocket/FIX API.

Committed records produce sequenced public market-data and private account
events only after their WAL sequence is durable. Both live publication and
cold replay use the same record visitors. UDP consumers detect packet gaps
and obtain replay over a venue-supplied reliable connection.

Public recovery starts from `Engine::market_snapshot(market_id)`, a complete
L3 book tagged with its durable WAL sequence, then resumes
`replay_public_events` after that record. The snapshot includes market status,
public order IDs, prices, and remaining quantities. Bids and asks are in exact
price/time priority. `Engine::market_catalog()` provides the committed market
definitions and statuses for discovery. Private recovery starts from
`Engine::account_snapshot(account)` and resumes `replay_private_events`.

The server exposes `UdpServer::checkpoint` so a long-running embedding process
can establish a durable snapshot boundary and compact covered WAL segments
without taking mutable ownership of the engine. A checkpoint does not publish
or send pending durable output; the next `poll` preserves normal WAL order.

## Durable state identity

The WAL directory is bound to a BLAKE3 fingerprint of a schema tag, the
`venue_id`, and the bootstrap market definitions (id, symbol, clearing mode,
asset IDs, tick, lot, minimum, limits, capacities). Startup compares before
serving.

Venue clearing uses WAL record version 4 and engine snapshot version 5.
Upgrade via a drain and reseed using the steps below. Preserve the old
binary with archived state and finish pending gateway commands before
switching the gateway to SBE schema 2.

Use [sequenced market commands](protocol.md#market-lifecycle) to list, pause,
resume, or retire markets on an existing WAL. Keep the bootstrap market
configuration with that WAL for restart and restore. WAL records and
checkpoints carry live definitions and statuses. Listing allocates a new
book at its configured capacity on the engine writer. Retirement releases
that book's storage after its orders are cancelled or filled.

Changes to `venue_id` or the bootstrap market definitions require a drain
and reseed:

1. Stop ingress; cancel every open order through the normal command path.
2. Stop the process and archive the WAL directory as an immutable audit
   artifact.
3. Apply the new configuration and start with a fresh, empty WAL directory.
4. Reconcile balances before reopening ingress.

## Bounded identity retention

Dedupe retains the last `command_window` commands per venue. A retry inside
the window replays its outcome; a retry at or below the evicted floor returns
`CommandExpired` rather than being re-run, because re-running it could
double-apply.

The engine has exactly one place a duplicate can enter: the venue boundary.
One `(venue, sequence)` lookup therefore covers the complete command and all
of its balance effects.

## Invariants worth asserting

Both are checked in tests after every operation and at every crash boundary:

- **Value conservation.** For every asset, `gross_deposited -
  gross_withdrawn` equals total holdings (`available + reserved` summed over
  accounts). Settlement only moves value between accounts.
- **Spot hold backing.** Each spot order holds exactly what its resting
  quantity owes (base for a sell, `price * quantity / SCALE` for a buy).
  Venue-cleared orders rely on the venue's own exposure records.

## Not implemented

- Stop-limit / stop-market, and good-til-date. See the README for why.
- Amend / cancel-replace.
- Auction uncrossing.
- Replication and automatic failover (planned; see `replication.md`).
- A public REST/WebSocket/FIX API or a reliable replay/snapshot server; these
  belong to the venue-facing process.
