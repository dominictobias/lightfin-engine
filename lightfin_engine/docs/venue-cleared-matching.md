# Matching for venue-cleared instruments

Lightfin can reuse its price-time matcher for venue-cleared orders. The book
works with order and account IDs, side, price, quantity, and execution
instructions. The coupling to spot is in the engine paths that plan, journal
and apply each command, and in the account events those records produce.
This design covers the changes needed to support venue clearing. The current
engine implements spot settlement.

## Engine changes

1. **Select clearing per market.** Start with a configured spot or venue-cleared
   mode in the durable market definition and include it in the configuration
   fingerprint. All replicas must agree on the mode used to interpret a
   record. Apply tick, lot, price protection, and work limits in both modes.
   Base and quote asset requirements and exact quote notional validation
   (`tick_size * lot_size` divisible by the fixed-point scale) belong to spot
   markets. Use the market's fixed-point quantity as contract quantity for
   venue-cleared markets. The venue owns the contract multiplier and instrument
   economics.
2. **Reuse the deterministic match plan.** Today `Engine::plan_place` checks
   spot funds before previewing the book and preflights both legs of settlement
   before journaling. Keep the same matcher, maker visit and WAL limits,
   ordered fills, recorded remainders, and disposition. For venue-cleared
   placements, accept risk authorization from the trusted gateway and omit
   the spot hold and settlement preflight. Keep gateway authorization and
   account ownership checks in the command path, with no remote risk call
   from the matching thread.
3. **Journal book effects independently of spot ledger effects.** Keep the
   order owner, maker/taker identities, prices, quantities, remainders, and
   execution time in the record. Make spot holds, captures, credits, and
   releases conditional on a recorded spot settlement payload. Carry the
   same distinction into open orders and snapshots. Today cancellation
   requires a ledger reservation, and `EngineState::apply_placed` settles
   both sides as it consumes each maker. Venue-cleared apply and cancel can
   use the same book mutations and ownership checks, with no ledger entries.
   Recovery applies the recorded effects and uses recorded priority to
   restore the book.
4. **Publish replayable lifecycle and execution events.** Keep the public
   trade and book events. Add private execution data with both order and
   account IDs, aggressor side, market, price, quantity, execution time,
   and a shared fill identity. Include command outcomes and order remainders
   in the private recovery contract so the venue can resolve pending places,
   cancels, and later amendments even after acknowledgements expire.
   The current spot `Fill`, cancel acknowledgement, and account snapshot
   carry settlement fields. Give venue-cleared fills, outcomes, and
   open-order snapshots representations that require only matching data.
   Derive live and replayed events from the same committed record.

## Venue exposure and command lifecycle

Persist each risk reservation and the exact outgoing command together in the
venue's transaction, keyed by `(venue_id, command_sequence)` and linked to
the order's `(order_venue_id, order_sequence)`. Assign a fresh order identity
to each new order. Serialize risk updates that affect the same account so
concurrent submissions see exposure already reserved by pending commands.

| Transition | Venue action |
| --- | --- |
| Submit a place | Authorize against positions and working orders. Reserve for the full requested exposure under the order's price protection and persist the command before sending it. |
| Commit a full or partial fill | Apply each execution once. Convert the filled portion of each order's reservation into position exposure and retain the working reservation for the actual resting remainder. Apply all effects from the WAL record and advance the replay cursor in one transaction. |
| Commit a rejected place or a terminal placement remainder | Release the unused reservation. For IOC, FOK and self-trade-prevention dispositions, account for any committed fills before releasing the quantity that did not rest. |
| Send a cancel | Keep the working reservation until the outcome is known. Apply any fills sequenced before the cancel, then release the cancelled remainder on a committed cancellation. A rejected cancel leaves the recorded order history authoritative. |
| Send an amend or cancel-replace | When atomic amendment is available, preauthorize the replacement while retaining coverage for the original. Reserve enough for every reachable outcome, including fills of the old order before the amend is sequenced. On success, use the committed fills and actual remainder to resize the reservation. On rejection, release the extra reservation and reconcile the original against intervening fills. |
| Lose the acknowledgement or leadership changes | Retain the reservation and resend the identical command with its original sequence. A committed retry recovers the original WAL sequence and outcome. If Lightfin returns `OutcomeExpired`, resolve the command from the durable outcome and execution history before releasing risk or submitting a replacement. |

Treat a command acknowledgement as a receipt for its durable outcome. The
venue can record that receipt separately and apply risk and position changes
in committed feed order. This prevents an acknowledgement arriving ahead of
earlier fills from releasing their collateral. The venue's own positions,
margin, funding, exercise, and settlement records remain authoritative.

## Execution identity and reconciliation

Within one authoritative WAL history, a public trade is identified by
`(wal_sequence, event_index)`. The public `Trade` event index is the
zero-based ordinal of its fill in the placement record. Several trades can
share a WAL sequence, and the maker and taker IDs alone need not identify a
trade across future amendments. Under the current spot private encoding,
the maker and taker reports for fill ordinal `i` have private event indexes
`2*i + 1` and `2*i + 2` respectively. The feeds have distinct event index
spaces. A venue-cleared execution should carry the fill ordinal explicitly
so both parties can be reconciled to the public trade without relying on
spot event layout.

Namespace persisted keys by WAL history when consuming multiple engines or
reseeding a cluster. A Raft leadership change preserves that history. Stream
epoch and packet sequence detect a live UDP discontinuity. On a gap or epoch
change, recover from the last committed venue cursor and apply complete WAL
records before rejoining the feed. Archive the execution and outcome history
needed for settlement before the engine compacts it. A snapshot can restore
open orders at a committed boundary. If a cursor has expired, use retained
executions or a reconciled venue checkpoint to account for the intervening
fills before resuming. An open-order snapshot alone cannot reconstruct those
fills.

The [three-node Raft test](../crates/consensus/tests/cluster.rs) commits a sweep
against two makers, removes the leader, and checks that the replacement
leader replays identical public trades and private effects at the same
coordinates. It retries the original sweep and verifies that the original
outcome comes back without a second WAL record, then fills the surviving
maker remainder under the new leader. This verifies the execution coordinates
using the existing spot path.

The [gateway protocol](protocol.md) documents acknowledgement, replay, and
the [market lifecycle](protocol.md#market-lifecycle). Atomic amendment remains
on the [roadmap](../../TODO.md#shared-trading-features). Product-specific guides
can build on these features and the venue-cleared lifecycle once implemented.
