# Matching for venue-cleared instruments

Lightfin sequences and matches venue-cleared orders in the same price-time
book used for spot. The venue owns pre-trade authorization, positions,
collateral, contract economics, and settlement.

## Configure a market

Set `clearing = "venue_cleared"` in the bootstrap market definition or
select venue clearing in a live `ListMarket` request. For bootstrap TOML,
omit the spot asset fields. For SBE listings, use zero asset IDs and
zero-filled asset symbols. Market catalog updates carry the clearing mode.

Prices and contract quantities use the same 1e8 scale as spot. Tick size,
lot size, price protection, quantity and work limits, time in force and
self-trade prevention apply to both modes. Spot markets also require an
exact quote amount at each tick and lot. The venue defines the contract
multiplier and price conventions.

Submit `Place` and `Cancel` from a trusted gateway with the `trading`
grant. Submitting a venue-cleared order represents the gateway's risk
authorization. Lightfin verifies gateway identity and order ownership,
then journals the book transition and command outcome. Spot records also
carry the ledger effects. Account snapshots provide the committed open
order, its remaining quantity and priority, and a hold for spot orders.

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

Within one authoritative WAL history, an execution is identified by
`(wal_sequence, fill_index)`. Each private `VenueExecution` carries the
maker and taker order and account IDs, market, aggressor side, price,
quantity, maker remainder, and execution time. The zero-based
`fill_index` equals the public `Trade.event_index`. The private stream
emits one execution per fill, in order, followed by `VenueOrderPlaced`
with the command identity, disposition, and filled and resting quantities.

`VenueOrderCancelled` identifies the command and cancelled quantity.
`CommandRejected` records the reason and the command identity. Resolve
a rejected place or cancel against the persisted outgoing command.
Spot fill reports retain their existing maker/taker index layout
`2*i + 1` and `2*i + 2` for fill ordinal `i`.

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

The [three-node Raft tests](../crates/consensus/tests/cluster.rs) verify
that a new leader replays identical spot and venue-cleared executions at
the original coordinates and returns the original receipt when the
gateway retries the sweep.

The [gateway protocol](protocol.md) documents acknowledgements, replay,
and market lifecycle. The [derivatives integration guides](derivatives-integration.md)
cover instrument mapping and clearing workflows for perpetual futures and options.
