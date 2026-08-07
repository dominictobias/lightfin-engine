use serde::{Deserialize, Serialize};

use super::ids::{AccountId, Amount, AssetId};

/// An account's holding of a single asset. `available` can be freely
/// withdrawn or reserved; `reserved` is held against in-flight orders and
/// can only be released (back to `available`) or captured (paid out).
/// `available + reserved` is the account's total holding. Reserve and
/// release only move funds between the two buckets; deposit, withdraw,
/// capture, and credit intentionally change the total.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Balance {
    pub available: Amount,
    pub reserved: Amount,
}

impl Balance {
    pub fn total(&self) -> Option<Amount> {
        self.available.checked_add(self.reserved)
    }
}

/// Sum of every account's balance for one asset, plus how many accounts hold
/// it. Audit/reconciliation reporting only - never read on any command
/// path, so overflow saturates rather than erroring.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetTotals {
    pub available: Amount,
    pub reserved: Amount,
    pub accounts: u64,
}

/// Cumulative external funding movements for one asset: gross value that has
/// entered via [`crate::Ledger::deposit`] and left via
/// [`crate::Ledger::withdraw`], plus how many of each have applied.
///
/// Only funding (money crossing the venue boundary) is counted here -
/// reserve/release/capture/credit only move value between accounts and are
/// deliberately excluded, so `gross_deposited - gross_withdrawn` is the net
/// external funding this venue has ever recorded for the asset.
///
/// For every asset, `gross_deposited - gross_withdrawn` must equal total
/// holdings ([`AssetTotals`]), because settlement only moves value between
/// accounts and never creates or destroys it.
/// [`crate::Ledger::funding_invariant_holds`] asserts exactly that.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingTotals {
    pub gross_deposited: Amount,
    pub gross_withdrawn: Amount,
    pub deposit_count: u64,
    pub withdraw_count: u64,
}

/// One asset's complete reconciliation view: current holdings alongside the
/// cumulative external funding that produced them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AssetSummary {
    pub totals: AssetTotals,
    pub funding: FundingTotals,
}

/// A durable hold against an account/asset balance, created by
/// [`crate::Ledger::reserve`] and resolved by release (returns `remaining` to
/// `available`) or one-or-more captures (permanently removes some/all of
/// `remaining` from `reserved`).
///
/// A reservation has no wall-clock expiry. Its lifetime is determined only by
/// durable order transitions, so replay never depends on elapsed time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    pub account: AccountId,
    pub asset: AssetId,
    pub remaining: Amount,
}
