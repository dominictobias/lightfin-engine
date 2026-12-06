# Integrate venue-cleared derivatives

Lightfin matches orders and publishes committed executions. The venue
authorizes orders and maintains positions, collateral, marks, funding,
exercise, and settlement. The four products below use the same Lightfin
command and feed contract. Their contract units and clearing workflows
differ. [Venue-cleared matching contract](venue-cleared-matching.md)

## List an instrument

Keep a durable instrument specification keyed by WAL history and `marketId`.
Store the version and effective boundary for any rule change used in replay.
Publish the mapping to the trading gateway, risk service, and clearing
projection before enabling order entry. For options, use a separate market ID
and symbol for each combination of underlying, expiration, strike, and right.

| Field | Where it goes |
| --- | --- |
| Market ID and symbol | List with `ListMarket.definition` or define a bootstrap market in the venue TOML. |
| Price tick and collar, quantity lot and limits, book capacity | Set `tickSize`, `minPrice`, `maxPrice`, `lotSize`, `minOrderSize`, `maxOrderQuantity`, `maxOrders`, and `maxPriceLevels` for the contract's order units. Price and quantity fields use integers scaled by 1e8. A premium tick of 0.05 is `5000000` and a lot of one contract is `100000000`. TOML takes decimal values. |
| Contract terms | Keep the multiplier, price quotation, underlying, collateral and settlement assets, and product-specific rules below in the venue specification. |

Send live listings with the `market_administration` grant. Record
`CommittedMarketChanged` and verify the active definition against `MarketListed`
or the committed market catalog before opening the venue gateway. The listing
starts `Active`. [SBE schema](../schema/lightfin.xml) · [Market lifecycle protocol](protocol.md#market-lifecycle)

## Send orders and apply committed effects

Use a gateway with the `trading` grant. Persist the risk reservation and the
exact outgoing `Place` bytes together under `(venueId, sequence)`. Send the
persisted, presequenced SBE frames through your venue SDK. A `Place` includes
a fresh `orderSequence`, account, market, side, order type, time in force,
price, and contract quantity. For a protected market order, set the price to
the worst permitted execution price for that side and use IOC or FOK.
Use ordinary `Place` for venue-authorized closes or liquidation orders that
trade on the book. Enforce position limits and any reduce-only policy in the
venue, accounting for pending and working orders. Send `Cancel` with a fresh
command sequence, the original order's gateway `venueId` and `orderSequence`,
and the owner account. Keep its remaining risk reserved until the committed
outcome. [Gateway protocol](protocol.md)

| Committed input | Venue projection |
| --- | --- |
| `VenueExecution` | Decode the actual match price and contract quantity. Apply both account legs using `aggressorSide` for the taker and the opposite side for the maker. Update the working maker to `makerRemainingQuantity` and deduplicate by `(history, walSequence, fillIndex)`. |
| `VenueOrderPlaced` | Finalize the taker's working reservation after the executions in that record. Use `restingQuantity` to retain exposure for the live remainder and release unused coverage. |
| `VenueOrderAmended` | Resolve the pending replacement using its command ID. Apply the executions and reconcile the original and replacement reservations in the same transaction, keeping coverage for the actual remainder at the replacement price. |
| `VenueOrderCancelled` | Release the committed `cancelledQuantity` from the working reservation after applying any preceding fills. |
| `CommandRejected` | Resolve the outgoing command by `(venueId, commandSequence)`. Release a rejected placement's pending reservation. For a rejected cancel, retain exposure according to the order's already committed history. |
| `MarketListed`, `MarketStatusChanged` | Apply the public catalog change in WAL order. Use the lifecycle receipt's WAL sequence as a boundary for private replay, even when that record has zero private events. |

Record `CommittedPlaced`, `CommittedVenueCancelled`, `CommittedRejected`,
and `CommittedMarketChanged` as receipts. Apply fills, positions, cash flows,
and reservation changes from complete committed records in order. Public
`Trade.eventIndex` has the same fill ordinal as `VenueExecution.fillIndex` and
can be used to cross-check the public feed. Join private executions to the
venue's instrument specification by market ID. [Private account state plane](protocol.md#private-account-state-plane)

## Linear perpetual futures

- **Instrument fields.** Store the underlying, quote and settlement currency,
  collateral policy, underlying units per contract, index and mark sources,
  funding schedule and rate rule, and settlement precision. The book price is
  quote currency per underlying unit. `Place.quantity` is the number of
  contracts under the configured lot size. [Example linear contract specifications](https://help.coinbase.com/en/global-exchange/perpetual-futures-basics/perpetual-futures-product-specifications)
- **Orders and clearing.** Send `Place` and `Cancel` through the shared path.
  On `VenueExecution`, move the two positions by the matched contract quantity.
  Convert to underlying units using the multiplier. For example, two long
  contracts of 0.01 BTC each opened at 50,000 USD/BTC and closed at 51,000
  produce `2 × 0.01 × (51000 − 50000) = 20 USD` of gross price P&L for that
  leg. Book funding in the venue against the position at the recorded funding
  boundary, separately from price P&L, using the archived rate and mark inputs.
- **Lifecycle.** Use `SetMarketStatus(Paused)` for a trading halt. Apply the
  venue's funding schedule across the halt and reconcile positions and funding
  before returning to `Active`. A perpetual has no scheduled expiry. On
  delisting, drain and retire the book and resolve positions using the venue's
  termination terms.

## Inverse perpetual futures

- **Instrument fields.** Store the underlying, quote currency, fixed quote
  face value per contract, underlying settlement asset, collateral policy,
  mark and index sources, funding schedule and rate rule, and coin settlement
  precision. The book price is quote currency per underlying unit and the
  order quantity is a contract count. [Example inverse contract rules](https://www.bybit.com/en/contract-rules?type=futureInverse)
- **Orders and clearing.** Send `Place` and `Cancel` using the quoted price
  and contract count. On `VenueExecution`, compute coin value using the fixed
  quote face value divided by the execution price. For two long contracts
  with 100 USD face value each, opened at 20,000 USD/BTC and closed at
  25,000, gross price P&L is `2 × 100 × (1/20000 − 1/25000) = 0.002 BTC`.
  Apply funding on the coin-denominated position value per the instrument
  rules. Reconcile both the number of contracts and the underlying-denominated
  ledger, using the recorded price inputs and rounding rules.
- **Lifecycle.** Pause and resume with `SetMarketStatus`. On delisting, drain
  and retire the book, record the termination reference and boundary, and
  settle remaining exposure in the contract's specified underlying asset.

## European cash-settled options

- **Instrument fields.** Store the underlying or index, call or put, strike,
  expiration, last trading time, exercise cutoff and policy, settlement
  reference and observation time, premium quotation and cash multiplier,
  settlement currency, and payment date or calendar rule. The book price is
  the premium per quoted unit. [Example European cash-settled specification](https://www.cboe.com/tradable_products/sp_500/spx_end_of_month_options/specifications)
- **Orders and clearing.** Send `Place` and `Cancel` against the individual
  series. Use `VenueExecution` to update long and short quantities and book
  the premium at the matched premium times the multiplier and contract count
  for a trade-paid premium model. The venue applies exercise at expiry and
  creates the cash credit and debit. For a call with strike 4000, official
  settlement value 4040, and a multiplier of 10 USD per point, one exercised
  contract pays the holder `max(4040 − 4000, 0) × 10 = 400 USD` before premium
  and fees. For a put, use `max(strike − settlement value, 0)`.
- **Lifecycle.** Fence placement and commit `Paused` at the designated end of
  trading. Drain and retire the series. Before paying exercise proceeds,
  reconcile the position at the trading cutoff and record the official
  settlement value, exercise decisions, and cash postings in the venue.

## American physically settled options

- **Instrument fields.** Store the underlying, call or put, strike, expiry,
  last trading time, exercise window and cutoff, assignment policy, premium
  units and multiplier, deliverable per contract, settlement currency, and
  delivery calendar. Keep any adjusted deliverable with the applicable
  contract specification. The book price is the premium and quantity is a
  contract count. [Example American physical settlement specification](https://www.theocc.com/clearance-and-settlement/clearing/equity-options-product-specifications)
- **Orders and clearing.** Use `Place` and `Cancel` for series trading and
  `VenueExecution` for positions and premium accounting. Accept exercise in
  the venue during the contract's exercise window, including while the book
  is active if the rules allow it. Serialize exercise and assignment with
  trade-derived position changes. Check available positions, cash, and
  deliverables while maintaining coverage for fills of pending and working
  orders. For a standard call on 100 shares at a strike of 50 USD, one
  exercise obligates the assigned writer to deliver
  100 shares against 5,000 USD from the holder. For a put, the holder delivers
  and the assigned writer pays. Persist exercise, assignment, and delivery
  instructions with stable IDs and reconcile delivery confirmations.
- **Lifecycle.** Fence placement, pause, and drain at the last trading
  cutoff, then retire the empty book. Keep the venue exercise workflow open
  through its own cutoff. Reconcile exercised and assigned quantities,
  expired positions, and unsettled deliveries independently of book status.

## Pause, drain, and retire a book

1. Fence new placements at the venue and send `SetMarketStatus(Paused)`.
   Resolve in-flight commands and record the committed pause WAL sequence.
   For a trading cutoff, replay through that boundary before finalizing
   the eligible positions. Schedule the fence against the venue's calendar.
   The committed pause establishes the matching boundary in WAL order.
2. Send individual `Cancel` commands for resting orders through their owning
   gateways. While `Paused`, Lightfin accepts cancels and rejects new places.
   Apply committed cancellation outcomes and verify the committed market
   snapshot has empty bids and asks. Reconcile working reservations before
   issuing `SetMarketStatus(Retired)`.
3. Verify the committed retirement and catalog status. Retain the instrument
   mapping for replay, funding, exercise, and settlement records. For a
   temporary halt, use `SetMarketStatus(Active)` from `Paused` after venue
   checks, then reopen the gateway. [Market lifecycle protocol](protocol.md#market-lifecycle)

## Recover and reconcile after a gap or restart

1. Persist the WAL history identifier and last fully applied private WAL
   sequence with the projection. On restart, packet gap, or stream epoch
   change, discard any partial record and open or keep buffering the live
   socket. Call `replay_private_batch` over a venue-served reliable channel
   with `RecoveryCursor::after_record(last_applied)`. Use the matching history
   and a replay source committed through the cursor. On an idle socket,
   check the reliable replay watermark to catch a lost tail datagram.
2. In one transaction per complete record, apply all events, record execution
   identities and resulting venue ledger changes, and advance the durable
   cursor. Page from `RecoveryCursor::after_record(batch.through)` even when
   the page contains zero private events. Replay through the first buffered
   live record used for handoff, skip covered events, then resume applying
   complete consecutive live records as checked by packet sequence. [Venue ledger recovery example](../../venue_go_example/README.md#recover-the-venue-ledger)
3. If replay returns `CursorUnavailable`, bridge the gap from archived
   committed executions and command outcomes or restore a reconciled venue
   checkpoint that covers it and resume from its completed WAL record.
   Compare working orders to committed account
   snapshots at their WAL sequences. Those snapshots provide open orders
   and remainders. Rebuild positions and settlement from the venue checkpoint,
   execution history, and venue journals. Keep affected trading and clearing
   fenced until gaps are resolved. [Committed replay protocol](protocol.md#private-account-state-plane)
4. At a common committed boundary, reconcile pending commands against
   receipts and private outcomes, open order IDs and remaining quantities
   against snapshots, and maker and taker quantities against the execution
   archive. Reconcile linear settlement cash or inverse settlement coins and
   funding by period. For options, reconcile premiums, positions eligible for
   exercise, exercises and assignments, and each cash or delivery obligation.
   Resume side effects from their durable venue operation IDs so retries reuse
   prior postings and instructions. After a cluster restore, verify the
   recovered history and command watermarks before reopening ingress. [Cluster-loss recovery](cluster-recovery.md)

Retain exact outgoing command bytes across reconnects. Retry ambiguous
submissions with their original sequence. If the engine returns
`OutcomeExpired`, resolve it from the venue's durable receipt and outcome
history before releasing exposure or issuing a new command. Journal funding,
exercise, and settlement with stable operation IDs, the applicable market and
WAL boundary, and the versioned inputs used to reproduce them.
