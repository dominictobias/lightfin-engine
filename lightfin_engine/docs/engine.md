# Engine design

This document fixes the implemented durability boundary for the
single-instance engine.

## The state machine

One command produces exactly one durable record. The engine:

1. **Deduplicates.** A `(client, sequence)` command id already in the retained
   window replays its recorded outcome without matching again.
2. **Validates and plans.** Tick/lot/collar/minimum checks, then a hold sized
   at the order's worst-case cost, then `OrderBook::preview_fills` - which
   computes the exact maker traversal a later apply will use, without
   mutating anything.
3. **Journals.** One record carrying the hold, every fill with each maker's
   exact remainder, the collateral released, the resting remainder, and the
   disposition.
4. **Applies.** `EngineState::apply` mutates books, balances, and the command
   log together.
5. **Acknowledges** - only after the record is fsynced.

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
3. Rebuild every book by inserting open orders in `(priority_sequence,
   order_id)` order - the exact order they gained priority.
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
`replay_public_events` after that record. The snapshot contains only public
order ids, prices, and remaining quantities; bids and asks are in exact
price/time priority. Private recovery similarly starts from
`Engine::account_snapshot(account)` and resumes `replay_private_events`.

The server exposes `UdpServer::checkpoint` so a long-running embedding process
can establish a durable snapshot boundary and compact covered WAL segments
without taking mutable ownership of the engine. A checkpoint does not publish
or send pending durable output; the next `poll` preserves normal WAL order.

## Durable state identity

The WAL directory is bound to a BLAKE3 fingerprint of a schema tag, the
`venue_id`, and every market's complete definition (id, symbol, asset ids,
tick, lot, minimum, limits, capacities). Startup compares before serving.

Runtime-only changes - WAL tuning, the command window - do not alter the
binding. Changing `venue_id`, adding/removing a market, or changing any market
field is an incompatible state change requiring a drain and reseed:

1. Stop ingress; cancel every open order through the normal command path.
2. Stop the process and archive the WAL directory as an immutable audit
   artifact.
3. Apply the new configuration and start with a fresh, empty WAL directory.
4. Reconcile balances before reopening ingress.

## Bounded identity retention

Dedupe retains the last `command_window` commands per client. A retry inside
the window replays its outcome; a retry at or below the evicted floor returns
`CommandExpired` rather than being re-run, because re-running it could
double-apply.

The engine has exactly one place a duplicate can enter: the client boundary.
One `(client, sequence)` lookup therefore covers the complete command and all
of its balance effects.

## Invariants worth asserting

Both are checked in tests after every operation and at every crash boundary:

- **Value conservation.** For every asset, `gross_deposited -
  gross_withdrawn` equals total holdings (`available + reserved` summed over
  accounts). Settlement only moves value between accounts.
- **Hold backing.** The number of open holds equals the number of open
  orders, and each order's hold is exactly what its remaining quantity owes
  (base for a sell, `price * quantity / SCALE` for a buy).

## Not implemented

- Stop-limit / stop-market, and good-til-date. See the README for why.
- Amend / cancel-replace.
- Auction uncrossing.
- Replication and automatic failover (planned; see `replication.md`).
- A public REST/WebSocket/FIX API or a reliable replay/snapshot server; these
  belong to the venue-facing process.
