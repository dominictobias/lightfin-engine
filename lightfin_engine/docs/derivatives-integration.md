# Integrate venue-cleared derivatives

Lightfin matches orders and publishes committed executions. The venue
authorizes orders and maintains positions, collateral, marks, funding,
exercise, and settlement. The products below use the same Lightfin
command and feed contract. Their contract units and clearing workflows
differ. [Venue-cleared matching contract](venue-cleared-matching.md)

## List an instrument

Create the contract in your venue catalog and open its order book in
Lightfin. Lightfin manages its write-ahead log (WAL), records commands such
as `ListMarket` and `Place`, and assigns each committed record a
`walSequence`. The steps below use one Lightfin engine or Raft cluster.

1. **Register the contract.** Choose an unused `uint16` book ID, such as
   `40`, and store the instrument specification under that `marketId` in
   your venue catalog. Keep the multiplier, price quotation, underlying,
   collateral and settlement assets, and the product-specific rules below.
   Use a separate market ID and symbol for each futures contract month or
   combination of option underlying, expiration, strike, and right.
2. **Define the book.** Set `ListMarket.definition.marketId = 40` for a live
   listing or set `id = 40` in the book's `[[market]]` entry in the bootstrap
   TOML. Check the proposed wire values against the table below. Use the same
   ID in `Place.marketId` to send orders to that book.
   [Bootstrap TOML example](../config/venue.example.toml) · [SBE schema](../schema/lightfin.xml)
3. **Verify activation.** Send a live listing with the
   `market_administration` grant. Save `CommittedMarketChanged.walSequence`
   as the first rule version's effective boundary and verify the `Active`
   definition against `MarketListed` or the committed market catalog. For a
   bootstrap market, use the bootstrap definition from the start of the log.
   Publish the verified mapping to trading, risk, and clearing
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

### Positive order prices

List a directly quoted contract only if its permitted order prices are
strictly positive. Lightfin uses unsigned 64-bit prices scaled by
`100000000` for `Place`, `Amend`, and the protection price on market
orders. The engine rejects a zero order price as `InvalidPrice`, and
the wire format cannot represent a negative price. Zero in `minPrice`
or `maxPrice` disables the respective collar bound. With no floor and
a tick of `0.05`, the smallest valid order price is `0.05`.
[Gateway protocol](protocol.md#order-prices)

Check the full permitted trading range when choosing instruments. For
example, CME's advisory covers NYMEX energy futures that can trade at zero
or negative prices. A venue-owned strike, mark, or settlement value can
have its own sign rules because it lives in the venue ledger. An option
with a zero strike can still use a positive premium in Lightfin.
[CME clearing advisory 20-160](https://www.cmegroup.com/notices/clearing/2020/04/Chadv20-160.html)

If a venue requires zero or negative prices in the order book, change the
price representation across matching, tick and collar validation, WAL
records, snapshots, feeds, and all SDK codecs together. Give disabled
collar bounds an explicit representation so zero can serve as an enabled
bound. Verify ordering, matching, and replay for prices on both sides of
zero before listing the instrument.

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
   change and exact outgoing bytes under `(venueId, sequence)`.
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
| `VenueExecution` | Decode the actual match price and contract quantity. Apply both account legs using `aggressorSide` for the taker and the opposite side for the maker. Update the working maker to `makerRemainingQuantity` and deduplicate by `(walSequence, fillIndex)`. |
| `VenueOrderPlaced` | Finalize the taker's working reservation after the executions in that record. Use `restingQuantity` to retain exposure for the live remainder and release unused coverage. |
| `VenueOrderAmended` | Resolve the pending replacement using its command ID. Reconcile `previousQuantity` with the original remainder at sequencing, then retain coverage for `restingQuantity` at the replacement price under the same order ID. |
| `VenueOrderCancelled` | Release the committed `cancelledQuantity` from the working reservation after applying any preceding fills. |
| `CommandRejected` | Resolve the outgoing command using the event's `venueId` and `commandSequence`. Release a rejected placement's pending reservation or a rejected amend's extra reservation. For a rejected amend or cancel, reconcile the working reservation against the fills and other outcomes already applied. |
| `MarketListed`, `MarketStatusChanged` | Apply the public catalog change in WAL order. Use the lifecycle receipt's WAL sequence as a boundary for private replay, even when that record has zero private events. |

For each execution, look up the contract by `VenueExecution.marketId`. Use
the latest rule version whose start sequence is at or before the event's
`walSequence`. Public `Trade.eventIndex` has the same fill ordinal as
`VenueExecution.fillIndex` and can be used to cross-check the public feed.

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

## Trade multiple legs

A `Place` targets one `marketId`. Each leg submitted as a separate
`Place` has its own command identity, WAL record, and committed outcome.
Packing the legs in one datagram preserves their independent outcomes.
`FillOrKill` covers the requested quantity in that order's book.
[Gateway framing and packing](protocol.md#packing)

For example, a calendar roll buys two near-month contracts and sells two
far-month contracts. The buy fills at WAL `180`. At WAL `181`, the
far-month book has insufficient bids at the protected sell price and the
sell receives a committed `NotFillable` rejection. The account's
near-month position increases by two contracts. A second attempt to
sell the far month can trade at a different price or still find
insufficient liquidity. Per-leg protection bounds each execution price.
The venue must account for the resulting unhedged position.

If the product allows independent execution, persist a venue strategy ID
with each leg's exact command bytes and reserve for the worst permitted
sequence of fills, including an unhedged leg. Apply each complete WAL
record in order and reconcile ambiguous outcomes before sending any
compensating order. A hedge or unwind is a fresh, risk-authorized command
with its own execution price and outcome.
[Venue exposure and command lifecycle](venue-cleared-matching.md#venue-exposure-and-command-lifecycle)

If traders can meet each other in a dedicated strategy book, the venue
can list the strategy as a separate instrument with fixed leg ratios and
a supported price convention. One execution in that book gives the venue
one committed input from which to post all associated obligations in a
venue transaction. This uses liquidity posted to the strategy book.
[Positive order prices](#positive-order-prices)

The products described in this guide use single-book orders. An
all-or-none guarantee across multiple outright books would require an
engine primitive. Before designing one, confirm eligible books and
liquidity, leg ratios, the net-price rule, priority, whether partial
execution in whole strategy units is allowed, and work limits. Sequence
and commit all legs of an execution as one bounded, replayable transition
with a durable outcome that retries can recover.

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

Persist each daily and final clearing run with its clearing date, `marketId`,
complete WAL boundary, contract version, and official price inputs. Use
stable venue operation IDs for cash postings and delivery instructions so
replay or retries reuse the same operations. [Recovery and reconciliation](#recover-and-reconcile-after-a-gap-or-restart)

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
  leg. For funding, multiply contracts by underlying units per contract and
  by the funding mark to get the position value in settlement currency.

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
  For funding, multiply contracts by the fixed quote face value and divide
  by the funding mark to get the position value in the underlying asset.

## Fund perpetual positions while trading stays open

These examples use separate BTC/USD books on the same Lightfin engine. The
linear contract is for `0.01 BTC` and settles in USD. The inverse contract
has a `100 USD` face value and settles in BTC. Both have a one-contract lot.
The venue's example rules define the 08:00 UTC funding cutoff as the commit
watermark sampled by its funding scheduler when the period comes due.

1. **Record the boundary.** Sample `committed_through` from a
   `replay_private_batch` response served from the current leader's committed
   WAL in a Raft deployment. Persist one boundary per market and funding
   period with the scheduled time, observation time, and contract version.
   A retry or leader change reuses the saved boundary. If
   the scheduled observation is lost before it can be recorded, use the
   venue's missed-cutoff rule and journal the decision. This policy assigns
   fills by WAL sequence at the observed watermark. A fill sequenced before
   08:00 UTC can land after the funding cutoff if it commits after the sample.
   [Committed replay protocol](protocol.md#public-market-data-exhaust)
2. **Reconcile the position at that boundary.** Suppose A starts long four
   contracts and B starts short four in each market. They close one contract
   against each other in the linear book at WAL `510` and one in the inverse
   book at `511`. The sampled `committed_through` is `511`. Replay complete
   private records until `batch.through >= 511` and compute the funding
   positions using effects through `511`, inclusive. Both books stay active.
   The linear IOC close at WAL `512` below affects the live position and is
   outside this funding period. If the live projection has passed `511`, use
   a versioned position view or reconstruct the boundary from an earlier
   checkpoint and complete records.
3. **Record inputs and post funding.** The venue's index source returns
   `24990 USD/BTC`. The venue applies its mark rule to obtain
   `25000 USD/BTC` and its funding rate rule to the period's inputs to obtain
   `+0.04%`. Archive the source observations, timestamps, rule version, final
   mark and rate, and any fallback decision. For this period A pays B on
   three contracts in each book. Round in each settlement asset under its
   contract rules and keep funding separate from trade P&L.
   [Linear and inverse funding calculations](https://www.bybit.com/en/help-center/article/Funding-fee-calculation)

| Contract | A pays B at WAL boundary `511` |
| --- | --- |
| Linear | `3 × 0.01 × 25000 × 0.0004 = 0.30 USD` |
| Inverse | `3 × 100 ÷ 25000 × 0.0004 = 0.0000048 BTC` |

Use a stable operation ID for each posting. On restart, recover the same
position boundary and inputs before retrying the ledger transaction.
Serialize postings with collateral and risk updates. [Recovery and reconciliation](#recover-and-reconcile-after-a-gap-or-restart)

### Submit a protected reduce-only close

In the linear book, A wants to sell up to the three remaining contracts.
The venue can enforce strict reduce-only for this close by sequencing one
nonresting order at a time for A's position. Use the same workflow in the
inverse book, where a buy reduces a short and price P&L settles in BTC.

1. **Fence the affected position.** Across all gateways and venue workflows,
   block competing orders and other actions that can change the position
   or leave fillable orders against it. Resolve committed outcomes for pending
   placements and amendments, cancel the account's working orders in the
   market, and apply complete records through those outcomes. A resting maker
   can fill before its cancel sequences. Confirm the position and empty
   working-order set before sizing the close. Keep the fence durable across
   retries and restarts.
2. **Send a protected order.** Use a fresh `Place` with `orderType = Market`,
   `timeInForce = ImmediateOrCancel`, `postOnly = False`, and quantity at most
   the reconciled absolute position. For A's sell, `price` is the minimum
   acceptable execution price. For a buy to close a short it is the maximum.
   Validate the protection price and quantity against tick, lot, and collar
   rules. For a USD `0.05` tick and minimum execution price of `24950.00`,
   encode `price = 2495000000000` and `quantity = 300000000` for three
   contracts. Use `FillOrKill` when the close must execute its full quantity
   at protected prices or produce zero fills. [SBE schema](../schema/lightfin.xml)
3. **Apply the complete outcome.** At WAL `512`, protected liquidity is
   available for two contracts. Apply the `VenueExecution` records at their
   actual prices. `VenueOrderPlaced` reports `filledQuantity = 200000000`,
   `restingQuantity = 0`, and `PartiallyFilledCancelled`. A remains long one
   contract. Release coverage for the unfilled portion after applying the
   whole record. While the outcome is uncertain, keep the fence and retry
   the original command bytes. To attempt the last contract, authorize a
   fresh order from the reconciled position and recheck price protection.

Lightfin matches using the submitted side, quantity, and price protection.
The venue must preserve enough reducible position for the entire order until
it sequences. An IOC remainder terminates with that command. If the venue
allows working reduce-only orders, it must ensure their fills can only move
the position toward zero, even when working and pending orders fill in an
unexpected order. [Venue exposure and command lifecycle](venue-cleared-matching.md#venue-exposure-and-command-lifecycle)

### Halt or delist a perpetual

- **Temporary halt.** Fence new placements and amendments, commit
  `SetMarketStatus(Paused)`, and replay complete records through its receipt
  sequence. Cancels can still drain working orders. Apply the instrument's
  funding schedule and reference-price fallback rules while halted. If a
  period is due during the halt, record that period's own cutoff and inputs
  under the same venue policy. Before committing `Active` and reopening order
  entry, reconcile funding and working-order reservations. Reauthorize or
  cancel any orders left working under the current risk inputs.
- **Delisting.** Use the committed pause as the final matching boundary.
  Reconcile positions there and resolve pending commands and working orders
  through the drain. Verify an empty committed book and commit `Retired`.
  Apply the instrument's final funding and termination rules to the
  reconciled positions. Record the pause boundary, any final funding
  boundary, and the official termination price with its source and rule
  version. Settle the linear book in USD and the inverse book in BTC using
  their respective price P&L formulas and stable posting IDs, then close the
  positions in the venue ledger. [Pause, drain, and retire a book](#pause-drain-and-retire-a-book)

For example, if A still holds one linear contract and three inverse contracts
at the respective delisting pauses, with a `24000 USD/BTC` basis and a venue
termination price of `25000 USD/BTC`, the price P&L is
`1 × 0.01 × (25000 − 24000) = 10 USD` and
`3 × 100 × (1/24000 − 1/25000) = 0.0005 BTC`. Post any final funding separately
under the contract's termination schedule.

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

### Expiry with a separate exercise cutoff

Consider a hypothetical cash-settled call with strike `4000` and a USD `10`
multiplier per point. Its venue rules end trading at 16:00 UTC and require
the venue to record exercise instructions by 16:30 UTC on expiry day. The
venue keeps accepting instructions after the book is paused or retired and
applies valid instructions at expiry using the official settlement value.
The holder starts the day long two contracts, bought at a premium of `12`
points each, and has a working offer to close both. The writer of the two
contracts buys one back just before the pause.

| Boundary | Venue reconciliation |
| --- | --- |
| Fill at WAL `410` | Apply `VenueExecution`. At a premium of `15` points, the seller receives USD `150` and the buyer pays USD `150`. Both positions shrink to one contract, and `makerRemainingQuantity` leaves one contract on the offer. The holder's net premium paid is `2 × 12 × 10 − 150 = 90 USD`. |
| Trading pause at WAL `411` | Record the `CommittedMarketChanged` sequence and replay complete private records through it. Verify `batch.through >= 411`, since the pause produces zero private events. Capture the expiry positions of one long and one short from the venue projection. |
| Book drain at WAL `412` | Apply `VenueOrderCancelled` for the remaining offer and release its order reservation. Verify the book is empty at a committed snapshot and retire it. Resolve any commands still pending against their committed outcomes. |
| Exercise cutoff at 16:30 UTC | The holder's instruction for one contract was durably recorded at 16:20 UTC. Reconcile the instruction journal against the positions at WAL `411`, then apply the venue's cutoff and allocation rules. |

The official settlement value is `4040`, so the exercised call creates a
USD `400` credit to the holder and a USD `400` debit to the assigned writer.
Post these separately from the trade premiums. Record the pause sequence
with the market ID, the venue instruction and assignment IDs, and the
versioned settlement input. Use those records to retry the same cash postings
and reconcile the series through payment. [Private account state plane](protocol.md#private-account-state-plane)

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

### A fill races an early exercise request

In this example, a holder owns two calls with a USD `50` strike and a
100-share deliverable. A one-contract sell order is working to close part
of the position. The holder submits a request to exercise exactly two
contracts while the series is active. The venue records the request as
pending, fences conflicting submissions for the holder across its gateways,
and sends `Cancel` for the working sell. The order can still fill until the
cancel is sequenced. [Example early exercise and assignment rules](https://www.optionseducation.org/optionsoverview/exercising-options)

1. At WAL `310`, another account buys the resting contract at a premium of
   USD `2.50` per share. Apply the complete fill record. `VenueExecution`
   credits the holder USD `250` of premium, reduces its long position to
   one, and gives the maker a `makerRemainingQuantity` of zero. The buyer
   opens one long contract and pays the premium.
2. At WAL `311`, the cancel receives `CommandRejected` with `OrderNotFound`.
   Apply complete records through `311` before resolving the exercise, even
   if `CommittedRejected` arrived first. Resolve outstanding placements and
   amendments, cancel any conflicting remainder, and reconcile open orders
   against a committed account snapshot at its WAL sequence. The earlier
   fill accounts for the missing order and sets the available exercise
   quantity to one. Reject the request for two under this example's
   exact-quantity rule.
3. A fresh instruction for one contract arrives inside the exercise window.
   Repeat the fencing and position checks and verify the holder has the
   strike cash. Apply the venue assignment rules to the reconciled short
   positions. In this example the eligible writer has two shorts and no
   pending or working orders in the series. Serialize its assignment with
   order authorization and check the share deliverable. In one venue
   transaction, consume one long and one short and create a delivery
   obligation for 100 shares from the writer against USD `5000` from the
   holder. The buyer of the resting order keeps one long and the writer
   keeps one short.

Persist the exercise, assignment, and delivery with stable venue operation
IDs, the contract version, and the complete committed WAL boundary used for
eligibility. Reconcile the delivery confirmations and keep subsequent risk
decisions aware of the resulting obligations. [Recovery and reconciliation](#recover-and-reconcile-after-a-gap-or-restart)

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

### Resume from a retained cursor

1. On restart, packet gap, stream epoch change, or idle timeout, discard
   any partial record and buffer the live feed. Call `replay_private_batch`
   over a venue-served reliable channel with
   `RecoveryCursor::after_record(last_applied)`. Use the same committed log
   history and, in a Raft cluster, serve replay from the current leader.
   An idle-time replay check can recover a lost tail datagram.
2. Verify that every record with events contains indexes `0` through
   `event_count - 1`. In one transaction per complete record, apply the
   executions and outcome in order, record their identities, and advance the
   durable cursor. After processing the batch, advance through its trailing
   records with zero private events. Page from
   `RecoveryCursor::after_record(batch.through)` even if the whole page is
   empty. `committed_through` is the sampled commit watermark. Use
   `batch.through` to determine how much of that prefix you have scanned.
3. Replay through the entire first buffered live record used for handoff.
   Skip covered events and check packet continuity as you resume applying
   complete live records. WAL sequences can skip on the private feed because
   some committed records have zero private events. If the replay source
   returns `CursorAhead`, verify the history and wait for a source committed
   through your saved cursor. [Committed replay protocol](protocol.md#private-account-state-plane) · [Venue ledger recovery example](../../venue_go_example/README.md#recover-the-venue-ledger)

Scope the catalog, command journal, execution IDs, and cursors to their WAL
history. Keep the same source identity across leader changes and restores
that continue that history. Assign a new identity to an independent log or
a fork. Retain the exact outgoing command bytes and retry ambiguous
submissions with their original sequence. Resolve `OutcomeExpired` from
the durable receipt and outcome history before releasing exposure or
issuing a new command.

### Bridge an expired cursor

Archive committed executions and their companion private outcomes before
compaction. Keep the record sequence, event indexes and counts, and the
contiguous range covered by each successful replay batch, including records
that produced zero private events. Keep the outgoing command journal and
the effective instrument rule history with the data needed for recovery.
Retain public lifecycle effects or a committed market catalog snapshot if
the projection also maintains listings and statuses. Store venue
checkpoints that pair the completed WAL cursor with positions, balances,
working and pending reservations, and the corresponding venue journal
position.

On `CursorUnavailable`, fence affected order authorization and clearing
while you rebuild. Use the archive to apply every missing private record
after the saved cursor through at least `first_available - 1`. Alternatively,
restore a reconciled venue checkpoint whose cursor reaches that boundary
and recover subsequent venue journal entries. Resume reliable replay from
the last completed record. If replay has compacted further, repeat the
bridge. Keep the fence in place if any part of the range or journal remains
unaccounted for.

For example, the venue restarts with a durable cursor at WAL `508`.
Replay returns `CursorUnavailable` with `first_available = 512`. The
archive proves that `509` had zero private events and contains both
complete perpetual close records at `510` and `511`, including each
execution and its placement outcome. Apply this range to recover the
three-contract funding positions at `511`. Resume with
`RecoveryCursor::after_record(511)`. The partial IOC close at `512`
then reduces the live linear position to one contract.

Compare the recovered working orders to `Engine::account_snapshot(account)`
at the snapshot's own WAL sequence. Match order IDs, prices, and remaining
quantities there using a projection at the same sequence. Account snapshots
cover open orders. Recover fills, positions, premiums, and cash or coin
balances from the venue checkpoint, archive, and journals. Reconcile pending
commands against committed outcomes and the execution archive against the
maker and taker postings. After a cluster restore, verify the recovered
history and gateway command watermarks before reopening ingress.
[Cluster-loss recovery](cluster-recovery.md)

### Recover funding, exercise, and settlement

Persist each clearing operation with a stable venue ID, market and log
identity, the inclusive committed WAL boundary used for its positions, the
contract rule version, and the exact venue inputs. Reconstruct positions
as of that boundary from a versioned projection or from an earlier
checkpoint and the intervening complete records. Include venue-side
position changes in their recorded order. Keep the eligibility boundary
and the venue ledger's posting order in the journal so a rebuild preserves
both even if a posting happened after later fills.

| Operation | Boundary and inputs to recover |
| --- | --- |
| Funding | Use the saved period watermark and the saved index, mark, rate, and rounding inputs. In the example, use the three-contract positions at `511` even after applying the IOC at `512`. |
| Exercise and assignment | For early exercise, use the boundary after resolving fills and conflicting orders, along with the recorded instruction and assignment. At expiry, use positions at the committed trading pause and instructions from the separate exercise cutoff. Recover the assigned quantities and cash or delivery terms. |
| Settlement | Use the committed pause for positions at expiry or delisting. Recover the official settlement input, contract version, and cash or delivery terms. Apply the drain records separately to resolve working-order reservations. |

Use the saved operation IDs to look up postings already made and to retry
pending ones. Record ledger effects and their completion state in the
same venue transaction. For external payments or deliveries, persist the
instruction before sending it and reconcile its recorded ID with the
recipient before retrying an ambiguous send. Reconcile funding by period,
exercise and assignment quantities, and each outstanding settlement
obligation before resuming the affected workflows.

## Run the derivatives integration tests

The transport test uses the Rust SDK against a live engine for the dated
future, option, and both perpetuals. It drops a private feed frame, replays
from the last complete record, and bridges a cursor expired by checkpointing.
The three-node Raft test verifies the original protected fill and its receipt
after a leader election. The Go SDK exercises both perpetuals and the JVM SDK
exercises the dated future and option against separately started local servers.

Run from the repository root with Rust, Go, and a JDK installed.

```sh
cargo test --manifest-path lightfin_engine/Cargo.toml -p lightfin-transport --test derivatives
cargo test --manifest-path lightfin_engine/Cargo.toml -p lightfin-consensus --test cluster automatic_failover_preserves_committed_state_and_execution_ids
cargo build --manifest-path lightfin_engine/Cargo.toml -p lightfin-server --bin lightfin
export LIGHTFIN_TEST_SERVER="$PWD/lightfin_engine/target/debug/lightfin"
(cd sdk/go && go test ./... -count=1)
(cd sdk/jvm && ./gradlew test --rerun)
```
