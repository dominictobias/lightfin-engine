use std::num::NonZeroU64;

use engine::{CommittedLog, record};
use lightfin_protocol::{AccountEvent, MarketEvent};
use thiserror::Error;

use crate::{PrivatePublishError, PublishError, visit_private_events, visit_public_events};

/// Last event a consumer applied. Replay emits events strictly after this
/// coordinate. `event_index == u32::MAX` means the entire WAL record was
/// applied, which allows replay to start after a compacted snapshot boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryCursor {
    pub wal_sequence: u64,
    pub event_index: u32,
}

impl RecoveryCursor {
    pub const fn after_event(wal_sequence: u64, event_index: u32) -> Self {
        Self {
            wal_sequence,
            event_index,
        }
    }

    pub const fn after_record(wal_sequence: u64) -> Self {
        Self {
            wal_sequence,
            event_index: u32::MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryEvent {
    pub wal_sequence: u64,
    pub event_index: u32,
    pub event: MarketEvent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrivateRecoveryEvent {
    pub wal_sequence: u64,
    pub event_index: u32,
    pub event_count: u32,
    pub event: AccountEvent,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplayResult {
    pub records_read: usize,
    pub events_visited: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayBatch {
    /// Last WAL sequence scanned, including records with no events on this feed.
    /// Use `RecoveryCursor::after_record(through)` for the next batch.
    pub through: u64,
    /// Commit watermark captured for this call.
    pub committed_through: u64,
    pub result: ReplayResult,
}

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("WAL recovery failed: {0}")]
    Wal(#[from] wal::WalError),
    #[error("durable record decode failed: {0}")]
    Engine(#[from] engine::EngineError),
    #[error("public event derivation failed: {0}")]
    Publish(#[from] PublishError),
    #[error("private event derivation failed: {0}")]
    PrivatePublish(#[from] PrivatePublishError),
    #[error(
        "recovery cursor WAL sequence {requested} is no longer retained; first available is {first_available}"
    )]
    CursorUnavailable {
        requested: u64,
        first_available: u64,
    },
    #[error("recovery cursor {requested} is ahead of the commit watermark {committed_through}")]
    CursorAhead {
        requested: u64,
        committed_through: u64,
    },
}

/// Re-derives public events through the commit watermark captured at entry.
///
/// This is a cold recovery primitive, so reading the WAL into allocated
/// buffers is intentional. The caller supplies the reliable unicast/TCP
/// delivery mechanism and may stop collecting whenever its venue catches
/// the live multicast stream.
pub fn replay_public_events(
    log: &CommittedLog,
    after: Option<RecoveryCursor>,
    visitor: impl FnMut(RecoveryEvent),
) -> Result<ReplayResult, ReplayError> {
    Ok(replay_public(log, after, None, visitor)?.result)
}

/// Replays at most `max_records` committed entries from the requested range,
/// ending at a record boundary.
pub fn replay_public_batch(
    log: &CommittedLog,
    after: RecoveryCursor,
    max_records: NonZeroU64,
    visitor: impl FnMut(RecoveryEvent),
) -> Result<ReplayBatch, ReplayError> {
    replay_public(log, Some(after), Some(max_records), visitor)
}

fn replay_public(
    log: &CommittedLog,
    after: Option<RecoveryCursor>,
    max_records: Option<NonZeroU64>,
    mut visitor: impl FnMut(RecoveryEvent),
) -> Result<ReplayBatch, ReplayError> {
    let (entries, mut batch) = committed_entries(log, after, max_records)?;
    for entry in entries {
        if entry.kind != wal::EntryKind::Normal || entry.payload.is_empty() {
            continue; // Consensus-only entries and term barriers have no effects.
        }
        let wal_sequence = entry.index;
        let record = record::decode(wal_sequence, &entry.payload)?;
        visit_public_events(&record, |event_index, event| {
            if after.is_none_or(|cursor| is_after(cursor, wal_sequence, event_index)) {
                batch.result.events_visited += 1;
                visitor(RecoveryEvent {
                    wal_sequence,
                    event_index,
                    event,
                });
            }
        })?;
    }
    Ok(batch)
}

/// Re-derives private account effects through the captured commit watermark.
///
/// The caller supplies reliable delivery and applies all events sharing a
/// WAL sequence atomically. A bootstrap snapshot at sequence `N` resumes with
/// `RecoveryCursor::after_record(N)`.
pub fn replay_private_events(
    log: &CommittedLog,
    after: Option<RecoveryCursor>,
    visitor: impl FnMut(PrivateRecoveryEvent),
) -> Result<ReplayResult, ReplayError> {
    Ok(replay_private(log, after, None, visitor)?.result)
}

/// Replays at most `max_records` committed entries from the requested range,
/// ending at a record boundary.
/// Start after a completed record to receive every index of each private record.
pub fn replay_private_batch(
    log: &CommittedLog,
    after: RecoveryCursor,
    max_records: NonZeroU64,
    visitor: impl FnMut(PrivateRecoveryEvent),
) -> Result<ReplayBatch, ReplayError> {
    replay_private(log, Some(after), Some(max_records), visitor)
}

fn replay_private(
    log: &CommittedLog,
    after: Option<RecoveryCursor>,
    max_records: Option<NonZeroU64>,
    mut visitor: impl FnMut(PrivateRecoveryEvent),
) -> Result<ReplayBatch, ReplayError> {
    let (entries, mut batch) = committed_entries(log, after, max_records)?;
    for entry in entries {
        if entry.kind != wal::EntryKind::Normal || entry.payload.is_empty() {
            continue; // Consensus-only entries and term barriers have no effects.
        }
        let wal_sequence = entry.index;
        let record = record::decode(wal_sequence, &entry.payload)?;
        visit_private_events(&record, |event_index, event_count, event| {
            if after.is_none_or(|cursor| is_after(cursor, wal_sequence, event_index)) {
                batch.result.events_visited += 1;
                visitor(PrivateRecoveryEvent {
                    wal_sequence,
                    event_index,
                    event_count,
                    event,
                });
            }
        })?;
    }
    Ok(batch)
}

fn is_after(cursor: RecoveryCursor, wal_sequence: u64, event_index: u32) -> bool {
    wal_sequence > cursor.wal_sequence
        || (wal_sequence == cursor.wal_sequence
            && cursor.event_index != u32::MAX
            && event_index > cursor.event_index)
}

fn committed_entries(
    log: &CommittedLog,
    after: Option<RecoveryCursor>,
    max_records: Option<NonZeroU64>,
) -> Result<(Vec<wal::WalEntry>, ReplayBatch), ReplayError> {
    let committed_through = log.commit_sequence();
    let dir = log.directory();
    let mut snapshot = wal::latest_snapshot_seq(dir)?.unwrap_or(0);
    loop {
        let start = replay_start(after, snapshot)?;
        if max_records.is_some()
            && let Some(cursor) = after
            && cursor.wal_sequence > committed_through
        {
            return Err(ReplayError::CursorAhead {
                requested: cursor.wal_sequence,
                committed_through,
            });
        }
        let through = max_records.map_or(committed_through, |limit| {
            start.saturating_add(limit.get()).min(committed_through)
        });
        match wal::replay_through(dir, start, through) {
            Ok(entries) => {
                let result = ReplayResult {
                    records_read: entries.len(),
                    events_visited: 0,
                };
                return Ok((
                    entries,
                    ReplayBatch {
                        through,
                        committed_through,
                        result,
                    },
                ));
            }
            Err(error) => {
                // A checkpoint publishes its snapshot before pruning segments.
                // Retry against that boundary without advancing the commit cap.
                // Buffer the complete range before handing events to visitors.
                let latest = wal::latest_snapshot_seq(dir)?.unwrap_or(0);
                if latest <= snapshot {
                    return Err(error.into());
                }
                snapshot = latest;
            }
        }
    }
}

fn replay_start(after: Option<RecoveryCursor>, snapshot: u64) -> Result<u64, ReplayError> {
    let Some(cursor) = after else {
        return Ok(snapshot);
    };
    let partial = cursor.event_index != u32::MAX;
    if cursor.wal_sequence < snapshot || (cursor.wal_sequence == snapshot && partial) {
        return Err(ReplayError::CursorUnavailable {
            requested: cursor.wal_sequence,
            first_available: snapshot.saturating_add(1),
        });
    }
    Ok(cursor.wal_sequence - u64::from(partial))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_boundary_requires_a_completed_record_cursor() {
        assert!(matches!(
            replay_start(Some(RecoveryCursor::after_event(5, 0)), 5),
            Err(ReplayError::CursorUnavailable {
                requested: 5,
                first_available: 6
            })
        ));
        assert!(matches!(
            replay_start(Some(RecoveryCursor::after_record(4)), 5),
            Err(ReplayError::CursorUnavailable {
                requested: 4,
                first_available: 6
            })
        ));
        assert_eq!(
            replay_start(Some(RecoveryCursor::after_record(5)), 5).unwrap(),
            5
        );
    }
}
