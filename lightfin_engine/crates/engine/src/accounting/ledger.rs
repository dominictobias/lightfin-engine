use ahash::AHashMap;
use serde::{Deserialize, Serialize};

use super::error::CoreError;
use super::ids::{AccountId, Amount, AssetId, ReservationId};
use super::model::{AssetSummary, AssetTotals, Balance, FundingTotals, Reservation};

/// A deterministic, IO-free balance state machine for every account in the
/// venue.
///
/// This type does no I/O whatsoever: it is the pure "business logic" half of
/// the exchange. The `engine` crate is responsible for journaling a durable
/// record *before* calling into these methods, and for periodically
/// serializing this whole struct out as a snapshot (it derives
/// `Serialize`/`Deserialize` for exactly that purpose).
///
/// A single instance calls these methods inline, inside the same critical
/// section that already appended one durable record covering the whole
/// transition. Dedupe belongs at the venue boundary (`engine::CommandLog`),
/// where one `(venue, sequence)` check covers the entire command rather than
/// each of its individual balance movements.
///
/// The practical consequence is that every method below either succeeds or
/// leaves the ledger byte-for-byte untouched. That is what lets the engine
/// treat a whole multi-fill trade as one all-or-nothing transition.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Ledger {
    balances: AHashMap<(AccountId, AssetId), Balance>,
    reservations: AHashMap<ReservationId, Reservation>,
    /// Durable per-asset funding audit trail: cumulative deposits and
    /// withdrawals ever applied. Written only on the cold deposit/withdraw
    /// path (never on the trade-settlement hot path) and read only by
    /// reconciliation tooling. Bounded by the asset universe.
    funding: AHashMap<AssetId, FundingTotals>,
}

impl Ledger {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn balance(&self, account: &AccountId, asset: &AssetId) -> Balance {
        self.balances
            .get(&(*account, *asset))
            .copied()
            .unwrap_or_default()
    }

    /// Every non-default balance held by one account. This is a cold read for
    /// snapshots and reconciliation; command processing never walks the map.
    pub fn account_balances(
        &self,
        account: AccountId,
    ) -> impl Iterator<Item = (AssetId, Balance)> + '_ {
        self.nonzero_balances()
            .filter_map(move |(owner, asset, balance)| {
                (owner == account).then_some((asset, balance))
            })
    }

    pub(crate) fn nonzero_balances(
        &self,
    ) -> impl Iterator<Item = (AccountId, AssetId, Balance)> + '_ {
        self.balances
            .iter()
            .filter_map(move |((owner, asset), balance)| {
                (*balance != Balance::default()).then_some((*owner, *asset, *balance))
            })
    }

    pub fn reservation(&self, reservation_id: &ReservationId) -> Option<&Reservation> {
        self.reservations.get(reservation_id)
    }

    pub(crate) fn reservations(&self) -> impl Iterator<Item = (ReservationId, Reservation)> + '_ {
        self.reservations.iter().map(|(&id, &hold)| (id, hold))
    }

    pub fn open_reservation_count(&self) -> usize {
        self.reservations.len()
    }

    /// Per-asset sum of every account's balance, for audit/reconciliation
    /// reporting (operator tooling only). O(accounts touching a non-default
    /// balance) - never called from a command path.
    pub fn asset_totals(&self) -> Result<AHashMap<AssetId, AssetTotals>, CoreError> {
        let mut totals: AHashMap<AssetId, AssetTotals> = AHashMap::new();
        for ((_, asset), balance) in &self.balances {
            let entry = totals.entry(*asset).or_default();
            let overflow = CoreError::AssetTotalsOverflow(*asset);
            entry.available = entry
                .available
                .checked_add(balance.available)
                .ok_or(overflow)?;
            entry.reserved = entry
                .reserved
                .checked_add(balance.reserved)
                .ok_or(overflow)?;
            entry.accounts += 1;
        }
        for (&asset, total) in &totals {
            total
                .available
                .checked_add(total.reserved)
                .ok_or(CoreError::AssetTotalsOverflow(asset))?;
        }
        Ok(totals)
    }

    /// Cumulative external funding recorded for one asset. Zeroed for an
    /// asset that has never been deposited or withdrawn.
    pub fn funding_for(&self, asset: &AssetId) -> FundingTotals {
        self.funding.get(asset).copied().unwrap_or_default()
    }

    /// The full per-asset funding audit trail. Empty until the first deposit.
    pub fn funding_totals(&self) -> AHashMap<AssetId, FundingTotals> {
        self.funding.clone()
    }

    /// One [`AssetSummary`] per asset with either a non-default balance or any
    /// funding history (an asset deposited then fully withdrawn keeps a
    /// funding record with zeroed holdings, and must still appear so
    /// reconciliation sees its withdrawals).
    pub fn asset_summaries(&self) -> Result<AHashMap<AssetId, AssetSummary>, CoreError> {
        let mut summaries: AHashMap<AssetId, AssetSummary> = AHashMap::new();
        for (asset, totals) in self.asset_totals()? {
            summaries.entry(asset).or_default().totals = totals;
        }
        for (asset, funding) in &self.funding {
            summaries.entry(*asset).or_default().funding = *funding;
        }
        Ok(summaries)
    }

    /// The venue-wide conservation check: for every asset, net external
    /// funding must exactly equal current holdings.
    ///
    /// This is a local, exact assertion over one map, cheap enough that tests
    /// run it after every single operation.
    pub fn funding_invariant_holds(&self) -> bool {
        let Ok(summaries) = self.asset_summaries() else {
            return false;
        };
        summaries.values().all(|summary| {
            let held = summary
                .totals
                .available
                .checked_add(summary.totals.reserved);
            let net = summary
                .funding
                .gross_deposited
                .checked_sub(summary.funding.gross_withdrawn);
            match (held, net) {
                (Some(held), Some(net)) => held == net,
                _ => false,
            }
        })
    }

    /// Funds entering the venue from outside (e.g. a confirmed on-chain
    /// deposit or bank transfer). Returns the new `available` balance.
    pub fn deposit(
        &mut self,
        account: AccountId,
        asset: AssetId,
        amount: Amount,
    ) -> Result<Amount, CoreError> {
        self.apply_funding(account, asset, amount, true)
    }

    /// Funds leaving the venue. Requires `available >= amount`.
    pub fn withdraw(
        &mut self,
        account: AccountId,
        asset: AssetId,
        amount: Amount,
    ) -> Result<Amount, CoreError> {
        self.apply_funding(account, asset, amount, false)
    }

    fn apply_funding(
        &mut self,
        account: AccountId,
        asset: AssetId,
        amount: Amount,
        deposit: bool,
    ) -> Result<Amount, CoreError> {
        let (available_after, funding) = self.funding_after(account, asset, amount, deposit)?;
        self.balances.entry((account, asset)).or_default().available = available_after;
        self.funding.insert(asset, funding);
        Ok(available_after)
    }

    /// Checks the account balance and the lifetime per-asset counters before
    /// either is changed. The engine calls this before writing its record.
    pub(crate) fn funding_after(
        &self,
        account: AccountId,
        asset: AssetId,
        amount: Amount,
        deposit: bool,
    ) -> Result<(Amount, FundingTotals), CoreError> {
        check_positive(amount)?;
        let balance = self.balance(&account, &asset);
        let mut funding = self.funding_for(&asset);
        let overflow = CoreError::FundingOverflow(asset);
        let available = if deposit {
            let balance_overflow = CoreError::BalanceOverflow { account, asset };
            let available = balance
                .available
                .checked_add(amount)
                .ok_or(balance_overflow)?;
            available
                .checked_add(balance.reserved)
                .ok_or(balance_overflow)?;
            funding.gross_deposited = funding
                .gross_deposited
                .checked_add(amount)
                .ok_or(overflow)?;
            funding.deposit_count = funding.deposit_count.checked_add(1).ok_or(overflow)?;
            available
        } else {
            let available =
                balance
                    .available
                    .checked_sub(amount)
                    .ok_or(CoreError::InsufficientFunds {
                        account,
                        asset,
                        available: balance.available,
                        amount,
                    })?;
            funding.gross_withdrawn = funding
                .gross_withdrawn
                .checked_add(amount)
                .ok_or(overflow)?;
            funding.withdraw_count = funding.withdraw_count.checked_add(1).ok_or(overflow)?;
            if funding.gross_withdrawn > funding.gross_deposited {
                return Err(overflow);
            }
            available
        };
        Ok((available, funding))
    }

    /// Atomically moves `amount` from `available` to `reserved`, iff
    /// `available` covers it.
    ///
    /// This is the no-double-spend primitive. The whole ledger has exactly one
    /// writer, so two orders against the same balance are serialized through
    /// this single check-and-move.
    pub fn reserve(
        &mut self,
        reservation_id: ReservationId,
        account: AccountId,
        asset: AssetId,
        amount: Amount,
    ) -> Result<Balance, CoreError> {
        check_positive(amount)?;
        if self.reservations.contains_key(&reservation_id) {
            return Err(CoreError::ReservationAlreadyExists(reservation_id));
        }
        let balance = self.balances.entry((account, asset)).or_default();
        if balance.available < amount {
            return Err(CoreError::InsufficientFunds {
                account,
                asset,
                available: balance.available,
                amount,
            });
        }
        let reserved_after = balance
            .reserved
            .checked_add(amount)
            .ok_or(CoreError::BalanceOverflow { account, asset })?;
        balance.available -= amount;
        balance.reserved = reserved_after;
        let after = *balance;
        self.reservations.insert(
            reservation_id,
            Reservation {
                account,
                asset,
                remaining: amount,
            },
        );
        Ok(after)
    }

    /// Returns a reservation's entire remaining held amount to `available`
    /// and removes it. Used on cancellation, and on any rejected order whose
    /// funds were already held.
    pub fn release(&mut self, reservation_id: ReservationId) -> Result<Amount, CoreError> {
        let reservation = self
            .reservations
            .get(&reservation_id)
            .copied()
            .ok_or(CoreError::ReservationNotFound(reservation_id))?;
        self.move_reserved_to_available(
            reservation.account,
            reservation.asset,
            reservation.remaining,
        )?;
        self.reservations.remove(&reservation_id);
        Ok(reservation.remaining)
    }

    /// Returns exactly `amount` from a reservation to `available`. The
    /// reservation stays live while it still holds a remainder, and is
    /// removed when this exhausts it. Returns the remaining held amount.
    ///
    /// Used for limit-buy price improvement: an order that reserved at its
    /// limit price but filled cheaper must give the difference straight back.
    pub fn release_amount(
        &mut self,
        reservation_id: ReservationId,
        amount: Amount,
    ) -> Result<Amount, CoreError> {
        check_positive(amount)?;
        let reservation = self
            .reservations
            .get(&reservation_id)
            .copied()
            .ok_or(CoreError::ReservationNotFound(reservation_id))?;
        if amount > reservation.remaining {
            return Err(CoreError::AmountExceedsReservation {
                reservation_id,
                amount,
                remaining: reservation.remaining,
            });
        }
        self.move_reserved_to_available(reservation.account, reservation.asset, amount)?;
        let remaining = reservation.remaining - amount;
        if remaining == 0 {
            self.reservations.remove(&reservation_id);
        } else {
            self.reservations
                .get_mut(&reservation_id)
                .expect("reservation was present")
                .remaining = remaining;
        }
        Ok(remaining)
    }

    /// Atomically captures `capture_amount` from a reservation and credits
    /// `credit_amount` of a (possibly different) asset to the reservation's
    /// own account.
    ///
    /// This is trade settlement's primitive: a fill always captures from and
    /// credits to the *same* account (what one side gives up and what it
    /// receives back). Applying both together makes a deterministic
    /// credit-side rejection (e.g. balance overflow) reject the capture too,
    /// so a rejection can never strand already-captured value with nowhere to
    /// land. On any error the ledger is left exactly as it was found.
    pub fn capture_and_credit(
        &mut self,
        reservation_id: ReservationId,
        capture_amount: Amount,
        credit_asset: AssetId,
        credit_amount: Amount,
    ) -> Result<(), CoreError> {
        check_positive(capture_amount)?;
        check_positive(credit_amount)?;
        let reservation = self
            .reservations
            .get(&reservation_id)
            .copied()
            .ok_or(CoreError::ReservationNotFound(reservation_id))?;
        if capture_amount > reservation.remaining {
            return Err(CoreError::AmountExceedsReservation {
                reservation_id,
                amount: capture_amount,
                remaining: reservation.remaining,
            });
        }

        // Preflight the credit before mutating anything. The capture side
        // cannot fail once the bound above passes, so proving the credit
        // lands first makes the pair atomic with no rollback path.
        let account = reservation.account;
        let credit_balance = self.balance(&account, &credit_asset);
        let credit_available_after = credit_balance.available.checked_add(credit_amount).ok_or(
            CoreError::BalanceOverflow {
                account,
                asset: credit_asset,
            },
        )?;
        credit_balance
            .reserved
            .checked_add(credit_available_after)
            .ok_or(CoreError::BalanceOverflow {
                account,
                asset: credit_asset,
            })?;

        let captured_from = self.balances.get_mut(&(account, reservation.asset)).ok_or(
            CoreError::ReservedBalanceUnderflow {
                account,
                asset: reservation.asset,
            },
        )?;
        captured_from.reserved = captured_from.reserved.checked_sub(capture_amount).ok_or(
            CoreError::ReservedBalanceUnderflow {
                account,
                asset: reservation.asset,
            },
        )?;

        self.balances
            .entry((account, credit_asset))
            .or_default()
            .available = credit_available_after;

        let remaining = reservation.remaining - capture_amount;
        if remaining == 0 {
            self.reservations.remove(&reservation_id);
        } else {
            self.reservations
                .get_mut(&reservation_id)
                .expect("reservation was present")
                .remaining = remaining;
        }
        Ok(())
    }

    fn move_reserved_to_available(
        &mut self,
        account: AccountId,
        asset: AssetId,
        amount: Amount,
    ) -> Result<(), CoreError> {
        let balance = self
            .balances
            .get_mut(&(account, asset))
            .ok_or(CoreError::ReservedBalanceUnderflow { account, asset })?;
        let reserved = balance
            .reserved
            .checked_sub(amount)
            .ok_or(CoreError::ReservedBalanceUnderflow { account, asset })?;
        let available = balance
            .available
            .checked_add(amount)
            .ok_or(CoreError::BalanceOverflow { account, asset })?;
        balance.reserved = reserved;
        balance.available = available;
        Ok(())
    }
}

fn check_positive(amount: Amount) -> Result<(), CoreError> {
    if amount == 0 {
        Err(CoreError::InvalidAmount(amount))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALICE: AccountId = AccountId(1);
    const BOB: AccountId = AccountId(2);
    const USD: AssetId = AssetId(1);
    const BTC: AssetId = AssetId(2);

    fn funded() -> Ledger {
        let mut ledger = Ledger::new();
        ledger.deposit(ALICE, USD, 1_000).unwrap();
        ledger.deposit(BOB, BTC, 500).unwrap();
        ledger
    }

    #[test]
    fn reserve_moves_available_into_reserved_without_changing_the_total() {
        let mut ledger = funded();
        let before = ledger.balance(&ALICE, &USD).total().unwrap();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        let after = ledger.balance(&ALICE, &USD);
        assert_eq!(after.available, 600);
        assert_eq!(after.reserved, 400);
        assert_eq!(after.total().unwrap(), before);
        assert!(ledger.funding_invariant_holds());
    }

    #[test]
    fn reserve_rejects_when_available_does_not_cover_it() {
        let mut ledger = funded();
        let error = ledger
            .reserve(ReservationId(1), ALICE, USD, 1_001)
            .unwrap_err();
        assert!(matches!(error, CoreError::InsufficientFunds { .. }));
        assert_eq!(ledger.balance(&ALICE, &USD).available, 1_000);
        assert_eq!(ledger.open_reservation_count(), 0);
    }

    #[test]
    fn a_reservation_id_cannot_be_reused_while_live() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 100).unwrap();
        let error = ledger
            .reserve(ReservationId(1), ALICE, USD, 100)
            .unwrap_err();
        assert_eq!(error, CoreError::ReservationAlreadyExists(ReservationId(1)));
        assert_eq!(ledger.balance(&ALICE, &USD).reserved, 100);
    }

    #[test]
    fn release_returns_the_whole_hold_and_retires_the_reservation() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        assert_eq!(ledger.release(ReservationId(1)).unwrap(), 400);
        assert_eq!(ledger.balance(&ALICE, &USD).available, 1_000);
        assert_eq!(ledger.balance(&ALICE, &USD).reserved, 0);
        assert_eq!(
            ledger.release(ReservationId(1)).unwrap_err(),
            CoreError::ReservationNotFound(ReservationId(1))
        );
    }

    #[test]
    fn partial_release_keeps_the_reservation_live_until_exhausted() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        assert_eq!(ledger.release_amount(ReservationId(1), 150).unwrap(), 250);
        assert!(ledger.reservation(&ReservationId(1)).is_some());
        assert_eq!(ledger.balance(&ALICE, &USD).available, 750);
        assert_eq!(ledger.release_amount(ReservationId(1), 250).unwrap(), 0);
        assert!(ledger.reservation(&ReservationId(1)).is_none());
        assert_eq!(ledger.balance(&ALICE, &USD).available, 1_000);
    }

    #[test]
    fn release_amount_rejects_more_than_is_held_without_mutating() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        let error = ledger.release_amount(ReservationId(1), 401).unwrap_err();
        assert!(matches!(error, CoreError::AmountExceedsReservation { .. }));
        assert_eq!(ledger.balance(&ALICE, &USD).reserved, 400);
        assert_eq!(ledger.balance(&ALICE, &USD).available, 600);
    }

    #[test]
    fn capture_and_credit_moves_both_legs_and_conserves_value() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        ledger
            .capture_and_credit(ReservationId(1), 400, BTC, 4)
            .unwrap();
        assert_eq!(ledger.balance(&ALICE, &USD).available, 600);
        assert_eq!(ledger.balance(&ALICE, &USD).reserved, 0);
        assert_eq!(ledger.balance(&ALICE, &BTC).available, 4);
        // The reservation is exhausted, so it is gone.
        assert!(ledger.reservation(&ReservationId(1)).is_none());
        // USD left the venue's holdings but was never withdrawn, so the
        // funding invariant must now fail - it only holds once the
        // counterparty's matching leg lands. See the engine's settlement,
        // which always applies both sides inside one transition.
        assert!(!ledger.funding_invariant_holds());
    }

    #[test]
    fn capture_and_credit_rejects_atomically_when_the_credit_would_overflow() {
        let mut ledger = Ledger::new();
        ledger.deposit(ALICE, USD, 1_000).unwrap();
        ledger.deposit(ALICE, BTC, Amount::MAX - 1).unwrap();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();

        let error = ledger
            .capture_and_credit(ReservationId(1), 400, BTC, 10)
            .unwrap_err();
        assert!(matches!(error, CoreError::BalanceOverflow { .. }));

        // Nothing moved: the capture did not happen either.
        assert_eq!(ledger.balance(&ALICE, &USD).reserved, 400);
        assert_eq!(ledger.balance(&ALICE, &USD).available, 600);
        assert_eq!(ledger.balance(&ALICE, &BTC).available, Amount::MAX - 1);
        assert_eq!(
            ledger.reservation(&ReservationId(1)).unwrap().remaining,
            400
        );
    }

    #[test]
    fn partial_capture_leaves_the_remainder_held() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        ledger
            .capture_and_credit(ReservationId(1), 100, BTC, 1)
            .unwrap();
        assert_eq!(
            ledger.reservation(&ReservationId(1)).unwrap().remaining,
            300
        );
        assert_eq!(ledger.balance(&ALICE, &USD).reserved, 300);
    }

    #[test]
    fn withdraw_cannot_touch_reserved_funds() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        let error = ledger.withdraw(ALICE, USD, 700).unwrap_err();
        assert!(matches!(error, CoreError::InsufficientFunds { .. }));
        ledger.withdraw(ALICE, USD, 600).unwrap();
        assert_eq!(ledger.balance(&ALICE, &USD).available, 0);
        assert!(ledger.funding_invariant_holds());
    }

    #[test]
    fn zero_amounts_are_rejected_everywhere() {
        let mut ledger = funded();
        assert_eq!(
            ledger.deposit(ALICE, USD, 0).unwrap_err(),
            CoreError::InvalidAmount(0)
        );
        assert_eq!(
            ledger.withdraw(ALICE, USD, 0).unwrap_err(),
            CoreError::InvalidAmount(0)
        );
        assert_eq!(
            ledger.reserve(ReservationId(9), ALICE, USD, 0).unwrap_err(),
            CoreError::InvalidAmount(0)
        );
    }

    #[test]
    fn funding_invariant_tracks_deposits_and_withdrawals_across_accounts() {
        let mut ledger = Ledger::new();
        ledger.deposit(ALICE, USD, 1_000).unwrap();
        ledger.deposit(BOB, USD, 250).unwrap();
        assert!(ledger.funding_invariant_holds());
        ledger.withdraw(ALICE, USD, 400).unwrap();
        assert!(ledger.funding_invariant_holds());

        let summary = ledger.asset_summaries().unwrap();
        let usd = summary.get(&USD).copied().unwrap();
        assert_eq!(usd.funding.gross_deposited, 1_250);
        assert_eq!(usd.funding.gross_withdrawn, 400);
        assert_eq!(usd.totals.available, 850);
        assert_eq!(usd.totals.accounts, 2);
    }

    #[test]
    fn a_fully_withdrawn_asset_still_reports_its_funding_history() {
        let mut ledger = Ledger::new();
        ledger.deposit(ALICE, USD, 100).unwrap();
        ledger.withdraw(ALICE, USD, 100).unwrap();
        let summaries = ledger.asset_summaries().unwrap();
        let usd = summaries.get(&USD).copied().unwrap();
        assert_eq!(usd.totals.available, 0);
        assert_eq!(usd.funding.gross_deposited, 100);
        assert_eq!(usd.funding.gross_withdrawn, 100);
        assert!(ledger.funding_invariant_holds());
    }

    #[test]
    fn a_snapshot_round_trip_reproduces_the_ledger_exactly() {
        let mut ledger = funded();
        ledger.reserve(ReservationId(1), ALICE, USD, 400).unwrap();
        ledger
            .capture_and_credit(ReservationId(1), 100, BTC, 1)
            .unwrap();

        let bytes = postcard::to_allocvec(&ledger).unwrap();
        let restored: Ledger = postcard::from_bytes(&bytes).unwrap();

        assert_eq!(restored.balance(&ALICE, &USD), ledger.balance(&ALICE, &USD));
        assert_eq!(restored.balance(&ALICE, &BTC), ledger.balance(&ALICE, &BTC));
        assert_eq!(
            restored.reservation(&ReservationId(1)),
            ledger.reservation(&ReservationId(1))
        );
        assert_eq!(restored.funding_totals(), ledger.funding_totals());
    }
}
