# Integrate venue-cleared derivatives

Lightfin matches orders and publishes committed executions. The venue
authorizes orders and maintains positions, collateral, marks, funding,
exercise, and settlement. The products below use the same Lightfin
command and feed contract. Their contract units and clearing workflows
differ. [Venue-cleared matching contract](venue-cleared-matching.md)

## List an instrument

1. **Register the contract.** Store the instrument specification under
   `(WAL history, marketId)` and give each rule version a committed WAL
   sequence from which it takes effect. Keep the multiplier, price quotation,
   underlying, collateral and settlement assets, and the product-specific
   rules below in the venue catalog. Use a separate market ID and symbol for
   each futures contract month or combination of option underlying,
   expiration, strike, and right.
2. **Check the book definition.** Use `ListMarket.definition` for live
   listings or define the market in the bootstrap TOML. Check the proposed
   wire values against the table below. [SBE schema](../schema/lightfin.xml)
3. **Verify activation.** Send a live listing with the
   `market_administration` grant. Save the `CommittedMarketChanged` WAL
   sequence as the initial effective boundary and verify the `Active`
   definition against `MarketListed` or the committed market catalog. For a
   bootstrap market, use the bootstrap definition from the start of that
   history. Publish the verified mapping to trading, risk, and clearing
   before enabling order entry. [Market lifecycle protocol](protocol.md#market-lifecycle)
4. **Version subsequent changes.** For a venue-only change, fence order
   entry and reconcile through a committed pause. Resolve in-flight commands
   and working orders whose authorizations would be affected before resuming.
   Persist the pending version with the resume command so a restart can
   recover the same transition. Record the committed resume sequence as the
   version's start before reopening ingress. If market `40` is listed at
   WAL `100` and resumes under a new fee rule at WAL `140`, apply the original
   rule to fills before `140` and the new rule to later fills. Keep both
   versions. Lightfin market definitions are fixed after listing. To change
   wire units or book parameters, list a new ID and symbol and keep the old
   mapping for replay and clearing.

| Fields | Checks |
| --- | --- |
| `marketId`, `symbol` | Use an unused `uint16` ID and an unused symbol. Live symbols are nonblank UTF-8 strings of up to 24 bytes with zero padding on the wire. IDs and symbols stay reserved after retirement. |
| `tickSize`, `minPrice`, `maxPrice` | Use a positive tick and align each enabled collar bound to that tick. If both bounds are enabled, the minimum must be at most the maximum. Zero disables the corresponding bound. |
| `lotSize`, `minOrderSize`, `maxOrderQuantity` | Use a positive lot and minimum. The minimum and any enabled maximum must be lot multiples, and the maximum must be at least the minimum. Zero disables the maximum. |
| `maxOrders`, `maxPriceLevels` | Use positive capacities with at most one price level per order slot. Live listings cap these at 1,000,000 order slots and 100,000 price levels. |

## Send orders and apply committed effects

1. **Encode and validate `Place` and `Amend`.** Convert from the listed price
   unit and contract quantity to SBE `uint64` values by multiplying by
   `100000000`. Use decimal or integer arithmetic and reject values that
   cannot be represented exactly within the codec's valid range. In bootstrap
   TOML, use quoted decimal values or already-scaled integers. For example, a
   premium of `12.35` with a tick of `0.05` encodes as `1235000000` with a
   tick of `5000000`. Five contracts with a one-contract lot encode as
   `500000000` with a lot of `100000000`, regardless of the cash multiplier.
   Check that price and quantity are positive tick and lot multiples within
   the enabled inclusive bounds. The price check also applies to a protected
   market order's worst execution price. Use IOC or FOK for that order type.
   [Wire framing](protocol.md#framing) · [Order validation](../crates/engine/src/lib.rs)
2. **Reserve and persist before sending.** Use a gateway with the `trading`
   grant. Serialize risk decisions for the account against its positions,
   working orders, and pending commands, including for venue-authorized
   closes and liquidations. Enforce position limits and reduce-only policies
   in the venue. In the same venue transaction, persist the reservation
   change and exact outgoing bytes under `(WAL history, venueId, sequence)`.
   Link the command to the order's `(venueId, orderSequence)`.
   Send the persisted, presequenced frames through your venue SDK. Use the
   original bytes and command sequence on retry. [Gateway protocol](protocol.md)
3. **Cover the order until the committed result.** Assign a fresh order
   sequence for `Place`. Use the original gateway, `orderSequence`, and owner
   account with a fresh command sequence for `Amend` or `Cancel`. For an
   amend, `quantity` is the desired working size at sequencing. Reserve for
   the replacement and any fills the original can still receive before the
   amend. For a cancel, keep the working reservation until the committed
   outcome. [Atomic amendment](protocol.md#atomic-amendment)
4. **Apply one complete WAL record at a time.** Apply executions in record
   order before the placement or amendment outcome. Commit ledger changes,
   reservation changes, and the replay cursor together. Record command
   acknowledgements, including `CommittedAmended`, as receipts. A receipt
   can arrive ahead of earlier fills, so wait for the projection to apply
   the complete record before releasing risk. [Private account state plane](protocol.md#private-account-state-plane)

| Committed input | Venue projection |
| --- | --- |
| `VenueExecution` | Decode the actual match price and contract quantity. Apply both account legs using `aggressorSide` for the taker and the opposite side for the maker. Update the working maker to `makerRemainingQuantity` and deduplicate by `(history, walSequence, fillIndex)`. |
| `VenueOrderPlaced` | Finalize the taker's working reservation after the executions in that record. Use `restingQuantity` to retain exposure for the live remainder and release unused coverage. |
| `VenueOrderAmended` | Resolve the pending replacement using its command ID. Reconcile `previousQuantity` with the original remainder at sequencing, then retain coverage for `restingQuantity` at the replacement price under the same order ID. |
| `VenueOrderCancelled` | Release the committed `cancelledQuantity` from the working reservation after applying any preceding fills. |
| `CommandRejected` | Resolve the outgoing command by `(venueId, commandSequence)` within its WAL history. Release a rejected placement's pending reservation or a rejected amend's extra reservation. For a rejected amend or cancel, reconcile the working reservation against the fills and other outcomes already applied. |
| `MarketListed`, `MarketStatusChanged` | Apply the public catalog change in WAL order. Use the lifecycle receipt's WAL sequence as a boundary for private replay, even when that record has zero private events. |

Join executions to the specification version effective at their `walSequence`
for that history and `marketId`. Public `Trade.eventIndex` has the same fill
ordinal as `VenueExecution.fillIndex` and can be used to cross-check the
public feed.

For example, a five-contract GTC placement at WAL `110` fills two and rests
three. Convert the two fills to position exposure and keep working coverage
for three. You send an amend for four contracts at a new price. A maker fill
at WAL `111` reduces the old order to two. The amend at WAL `112` reports
`previousQuantity` of two, fills one at its execution price, and rests three
at the replacement price. Apply that fill and keep working coverage for
three under the same order ID. You send a cancel, then another maker fill at
WAL `113` reduces the remainder to two. The cancel at WAL `114` releases
coverage for those two contracts. All quantities in this example are in
contracts before wire scaling.

## Dated futures

This example uses a hypothetical March 2027 contract for 100 units of a
commodity, quoted in USD per unit. Each account trades a whole number of
contracts. The same matching workflow supports either settlement method.

### List the March contract

On 1 March, list `COM-2027-03` as market `70` with a USD `0.05` tick and a
one-contract lot. The wire tick is `5000000` and the wire lot is `100000000`.
Bind the venue specification to the committed `ListMarket` record. If you
offer both cash-settled and physically delivered series, assign each a
distinct market ID and symbol.

In the venue specification, record the contract multiplier, USD settlement
precision, and the sources, observation windows, and fallback rules for the
official daily and final settlement prices. Set the trading and clearing
calendar, including the time zone, holidays, last trading time, and the
business-day rule for payment or delivery. The example uses a 16:00 UTC
session close, last trading on Friday 19 March, and settlement on the next
clearing business day, Monday 22 March. A physical contract also specifies
the deliverable and grade, eligible locations, notice and allocation rules,
delivery window, and invoice calculation. [CME final settlement examples](https://www.cmegroup.com/market-data/final-settlements.html)

### Post daily variation margin

On 18 March, account A buys two contracts from B at USD `100.00` per unit.
The venue applies both legs of `VenueExecution` and records A at `+2` and B
at `−2`. At the session close, it fences order entry and pauses the book at
WAL `230`. Its clearing service replays through that record, obtains the
official daily settlement price of `101.00` from the specified source, and
posts `2 × 100 × (101.00 − 100.00) = 200.00 USD` to A and `−200.00 USD` to B.
Both carry their open positions forward at the `101.00` settlement basis.

For this contract, compute the rounded USD value of one contract at each
price before taking differences. For each account, mark the signed opening
position from the previous settlement price to today's price and mark each
fill in the session from its execution price to today's price. Use positive
fill quantities for buys and negative quantities for sells. This includes
trades that close positions during the session. [CME settlement variation calculations](https://www.cmegroup.com/clearing/files/CME-Money-Calculations-Futures-and-Options.pdf)

### Reconcile expiry and settle

The venue resolves outstanding submissions from the previous session and
resumes the market on 19 March. At the last trading cutoff it fences new
placements and amendments and submits `SetMarketStatus(Paused)`. The calendar
sets when the venue initiates the stop. The committed pause sets the boundary
for matching in WAL order.

| WAL sequence | Committed result | Venue action |
| --- | --- | --- |
| `240` | A's sell fills one contract at `101.50` against B's resting bid for two. | Apply `VenueExecution`. A carries `+1` and B carries `−1`. B has one contract still working. |
| `241` | `CommittedMarketChanged` confirms `Paused`. | Save the pause sequence and replay complete private records through it. The pause emits zero private events. Verify coverage with `batch.through >= 241`. The expiry positions at that boundary are `+1` and `−1`. |
| `242` | A placement already in flight reaches the paused market and receives a committed `MarketUnavailable` rejection. | Release the pending reservation when applying `CommandRejected`. |
| `243` | B's gateway cancels the remaining bid. | Release the working order reservation on `VenueOrderCancelled`. Verify an empty committed book and commit `SetMarketStatus(Retired)`. |

The venue obtains the official final settlement price of USD `102.00` per
unit. For A, the two contracts carried into the day contribute
`2 × 100 × (102.00 − 101.00) = 200.00 USD`. The sell contributes
`−1 × 100 × (102.00 − 101.50) = −50.00 USD`. The final variation is therefore
`+150.00 USD` for A and `−150.00 USD` for B. Book that amount once in either
settlement method.

- **Cash settlement.** Use the final variation as the final cash amount
  under the example's rules. On 22 March, settle the payable and receivable
  and close the remaining futures positions in the venue ledger.
- **Physical delivery.** Convert the reconciled futures positions into a
  delivery obligation between A and B under the venue's allocation rules. The
  invoice uses the final settlement price with no adjustments. On 22 March,
  B delivers 100 units to A against `100 × 102.00 = 10200.00 USD`. Track this
  exchange separately from final variation and close the delivery obligation
  after both legs are confirmed. [CME cash settlement and physical delivery](https://www.cmegroup.com/articles/2025/cash-settlement-vs-physical-delivery.html)

Persist each daily and final clearing run with its clearing date, WAL history,
market ID, complete WAL boundary, contract version, and official price
inputs. Use stable venue operation IDs for cash postings and delivery
instructions so replay or retries reuse the same operations. [Recovery and reconciliation](#recover-and-reconcile-after-a-gap-or-restart)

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
