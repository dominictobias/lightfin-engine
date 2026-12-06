# Matching for venue-cleared instruments

Lightfin sequences and matches orders in a price-time book. Venue clearing
works for spot and derivatives. In this mode the venue owns pre-trade
authorization, user balances, positions, collateral, fees, and settlement.

## Configure a market

List a market in the bootstrap TOML or with a sequenced `ListMarket`
command. Keep the instrument's assets and settlement rules in the venue's
market catalog, keyed by Lightfin market ID.

Prices and quantities use a 1e8 scale. Lightfin enforces tick size, lot
size, price protection, quantity and work limits, time in force and
self-trade prevention. The venue defines price and quantity conventions.

Submit `Place` and `Cancel` from a trusted gateway with the `trading`
grant. Submitting a venue-cleared order represents the gateway's risk
authorization. Lightfin verifies gateway identity and order ownership,
then journals the book transition and command outcome. Map venue trading
accounts to stable `u64` account IDs for order ownership and self-trade
prevention. The venue can use its own IDs and account structure in its ledger.
Account snapshots provide committed open orders, their remaining quantities
and priorities.

## Settle spot trades in the venue ledger

Authorize the order and reserve buying power or inventory under the venue's
risk rules before submitting it. On each committed
`VenueExecution`, identify the buyer and seller from `aggressorSide`, look
up the base and quote assets by market ID, and post both legs at the matched
price and quantity. Debit quote and credit base for the buyer, and debit
base and credit quote for the seller. Apply the venue's precision, rounding,
and maker and taker fee rules. The venue's ledger is authoritative for user
balances, deposits, and withdrawals.

Lightfin keeps order and execution state for these markets. The venue stores
balances and holds, and handles ledger calls before order entry or after
commit. If posting falls behind, keep affected funds reserved until the
committed record has been applied. Serialize reservations with withdrawals
and other activity that can spend the same balances.

## Venue exposure and command lifecycle

Persist each risk reservation and the exact outgoing command together in the
venue's transaction, keyed by `(venue_id, command_sequence)` and linked to
the order's `(order_venue_id, order_sequence)`. Assign a fresh order identity
to each new order. Serialize risk updates that affect the same account so
concurrent submissions see exposure already reserved by pending commands.

| Transition | Venue action |
| --- | --- |
| Submit a place | Authorize against balances, positions, and working orders as applicable. Reserve for the full requested exposure under the order's price protection and persist the command before sending it. |
| Commit a full or partial fill | Apply each execution once. Settle the filled portion or convert it to position exposure and retain the working reservation for the actual resting remainder. Apply all effects from the WAL record and advance the replay cursor in one transaction. |
| Commit a rejected place or a terminal placement remainder | Release the unused reservation. For IOC, FOK and self-trade-prevention dispositions, account for any committed fills before releasing the quantity that did not rest. |
| Send a cancel | Keep the working reservation until the outcome is known. Apply any fills sequenced before the cancel, then release the cancelled remainder on a committed cancellation. A rejected cancel leaves the recorded order history authoritative. |
| Send an amend or cancel-replace | Preauthorize the replacement while retaining coverage for the original. Reserve enough for every reachable outcome, including fills of the old order before the amend is sequenced. On `VenueOrderAmended`, apply the replacement fills and resize the reservation to the actual remainder under the same order ID. On rejection, release the extra reservation and reconcile the original against intervening fills. |
| Lose the acknowledgement or leadership changes | Retain the reservation and resend the identical command with its original sequence. A committed retry recovers the original WAL sequence and outcome. If Lightfin returns `OutcomeExpired`, resolve the command from the durable outcome and execution history before releasing risk or submitting a replacement. |

Treat a command acknowledgement as a receipt for its durable outcome. The
venue can record that receipt separately and apply risk and position changes
in committed feed order. This prevents an acknowledgement arriving ahead of
earlier fills from releasing their collateral. The venue's own balances,
positions, margin, funding, exercise, and settlement records remain authoritative.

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
that a new leader replays identical executions at
the original coordinates and returns the original receipt when the
gateway retries the sweep.

The [gateway protocol](protocol.md) documents acknowledgements, replay,
and market lifecycle. The [derivatives integration guides](derivatives-integration.md)
cover instrument mapping and clearing workflows for perpetual futures and options.
