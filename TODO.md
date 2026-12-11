# TODO

## Lightfin support for venue-implemented derivatives

Lightfin provides order matching, market lifecycle controls, and replayable
execution data. The venue owns instrument rules, risk, positions, collateral,
funding, exercise, and settlement.

### Integration documentation

- [x] Add a listing and order-entry checklist to the guide. Show how venues map
      contract terms and effective rule versions to market IDs and WAL history,
      validate price and quantity units against the wire format, and keep risk
      reservations aligned with committed placements, fills, amends, and cancels.
      [Derivatives integration](lightfin_engine/docs/derivatives-integration.md)
- [x] Add a dated futures walkthrough from listing a contract month through
      daily variation margin and final cash settlement or physical delivery. Show
      where the venue supplies settlement prices, delivery terms, and calendar rules,
      and how it uses the committed pause boundary to reconcile expiry positions.
      [Dated futures walkthrough](lightfin_engine/docs/derivatives-integration.md#dated-futures)
- [x] Extend the options walkthroughs with a fill racing early exercise and an
      expiry with a distinct exercise cutoff. Show which Lightfin records the venue
      uses to reconcile premium, positions, and working orders before applying its
      exercise, assignment, or delivery rules.
      [Early exercise](lightfin_engine/docs/derivatives-integration.md#a-fill-races-an-early-exercise-request) ·
      [Expiry](lightfin_engine/docs/derivatives-integration.md#expiry-with-a-separate-exercise-cutoff)
- [x] Extend the linear and inverse perpetual walkthroughs. Show how a venue
      records a funding cutoff against committed fills while trading stays open,
      applies its own index and mark inputs, and handles a halt or delisting. Show
      how the venue sends protected close orders and handles partial fills, and
      document the sequencing constraints for strict reduce-only behavior.
      [Perpetual funding and closes](lightfin_engine/docs/derivatives-integration.md#fund-perpetual-positions-while-trading-stays-open)
- [x] Document how to recover a venue projection using complete committed WAL
      records, snapshots, and archived executions. Show how to tie venue-side
      funding, exercise, and settlement operations to a committed boundary and
      recover after a replay cursor expires.
      [Projection recovery and reconciliation](lightfin_engine/docs/derivatives-integration.md#recover-and-reconcile-after-a-gap-or-restart)

### Engine and SDK compatibility

- [x] Document the current positive-price limit. If a target instrument needs
      zero or negative order prices, extend matching, collars, WAL, snapshots,
      feeds, and SDK codecs together. [Positive order prices](lightfin_engine/docs/derivatives-integration.md#positive-order-prices)
- [x] Benchmark cutoff and emergency-cancel latency from 64 to 1,000,000
      orders, including contention from another market. Record when a venue's
      deployment targets would justify evaluating sequenced controls with
      bounded work and replayable outcomes.
      [Cutoff and emergency-cancel benchmarks](lightfin_engine/docs/performance-experiments.md#committed-market-cutoff-and-emergency-cancel)
- [x] Validate any requirement for atomic multileg execution against the
      single-book command model. Document the legging risk of independent orders
      and identify which confirmed product requirements would call for an atomic
      matching primitive. [Multileg execution](lightfin_engine/docs/derivatives-integration.md#trade-multiple-legs)
- [x] Test representative futures, option, and linear and inverse perpetual
      order flows through the engine and SDKs. Verify tick and lot validation, fills
      and remainders, cutoff ordering, protected IOC/FOK behavior, and market drain
      and retirement. Verify that command retries, feed gaps, and leader failover
      preserve execution identities and committed outcomes. Use the documented
      recovery paths to exercise both available and expired replay cursors.
      [Derivatives integration tests](lightfin_engine/docs/derivatives-integration.md#run-the-derivatives-integration-tests)

## Venue examples

- [ ] Remove `sdk/rust/examples` and `make venue_rust_example/` and `venue_java_example/`, mirroring `venue_go_example/`. Only pick up once derivs examples are in `venue_go_example/`.

## Perf

- [ ] Evaluate if it's worth doing a UDP raft connection i.e. how much of TCP do we have to re-implement, and would we get a noticeable TPS improvement.
