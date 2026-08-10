use std::path::Path;

use engine::record;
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
}

/// Re-derives public events from retained durable records.
///
/// This is a cold recovery primitive, so reading the WAL into allocated
/// buffers is intentional. The caller supplies the reliable unicast/TCP
/// delivery mechanism and may stop collecting whenever its client catches
/// the live multicast stream.
pub fn replay_public_events(
    dir: &Path,
    after: Option<RecoveryCursor>,
    mut visitor: impl FnMut(RecoveryEvent),
) -> Result<ReplayResult, ReplayError> {
    let replay_after = replay_start(after);
    let entries = wal::replay_after(dir, replay_after)?;
    validate_cursor(dir, after, &entries)?;

    let mut result = ReplayResult {
        records_read: entries.len(),
        events_visited: 0,
    };
    for entry in entries {
        if entry.kind != wal::EntryKind::Normal {
            continue; // Consensus-only entries derive no public events.
        }
        let wal_sequence = entry.index;
        let record = record::decode(wal_sequence, &entry.payload)?;
        visit_public_events(&record, |event_index, event| {
            if after.is_none_or(|cursor| is_after(cursor, wal_sequence, event_index)) {
                result.events_visited += 1;
                visitor(RecoveryEvent {
                    wal_sequence,
                    event_index,
                    event,
                });
            }
        })?;
    }
    Ok(result)
}

/// Re-derives private account effects from retained durable records.
///
/// The caller supplies reliable delivery and applies all events sharing a
/// WAL sequence atomically. A bootstrap snapshot at sequence `N` resumes with
/// `RecoveryCursor::after_record(N)`.
pub fn replay_private_events(
    dir: &Path,
    after: Option<RecoveryCursor>,
    mut visitor: impl FnMut(PrivateRecoveryEvent),
) -> Result<ReplayResult, ReplayError> {
    let entries = wal::replay_after(dir, replay_start(after))?;
    validate_cursor(dir, after, &entries)?;

    let mut result = ReplayResult {
        records_read: entries.len(),
        events_visited: 0,
    };
    for entry in entries {
        if entry.kind != wal::EntryKind::Normal {
            continue; // Consensus-only entries derive no private events.
        }
        let wal_sequence = entry.index;
        let record = record::decode(wal_sequence, &entry.payload)?;
        visit_private_events(&record, |event_index, event_count, event| {
            if after.is_none_or(|cursor| is_after(cursor, wal_sequence, event_index)) {
                result.events_visited += 1;
                visitor(PrivateRecoveryEvent {
                    wal_sequence,
                    event_index,
                    event_count,
                    event,
                });
            }
        })?;
    }
    Ok(result)
}

fn replay_start(after: Option<RecoveryCursor>) -> Option<u64> {
    after.and_then(|cursor| {
        if cursor.event_index == u32::MAX {
            Some(cursor.wal_sequence)
        } else {
            cursor.wal_sequence.checked_sub(1)
        }
    })
}

fn is_after(cursor: RecoveryCursor, wal_sequence: u64, event_index: u32) -> bool {
    wal_sequence > cursor.wal_sequence
        || (wal_sequence == cursor.wal_sequence
            && cursor.event_index != u32::MAX
            && event_index > cursor.event_index)
}

fn validate_cursor(
    dir: &Path,
    after: Option<RecoveryCursor>,
    entries: &[wal::WalEntry],
) -> Result<(), ReplayError> {
    let Some(cursor) = after else {
        return Ok(());
    };
    if let Some(snapshot) = wal::load_latest_snapshot(dir)?
        && (cursor.wal_sequence < snapshot.index
            || (cursor.wal_sequence == snapshot.index && cursor.event_index != u32::MAX))
    {
        return Err(ReplayError::CursorUnavailable {
            requested: cursor.wal_sequence,
            first_available: snapshot.index.saturating_add(1),
        });
    }
    if let Some(first) = entries.first()
        && cursor.event_index != u32::MAX
        && first.index > cursor.wal_sequence
    {
        return Err(ReplayError::CursorUnavailable {
            requested: cursor.wal_sequence,
            first_available: first.index,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_boundary_requires_a_completed_record_cursor() {
        let dir = tempfile::tempdir().unwrap();
        wal::write_snapshot(dir.path(), 5, 0, b"snapshot").unwrap();

        assert!(matches!(
            validate_cursor(dir.path(), Some(RecoveryCursor::after_event(5, 0)), &[]),
            Err(ReplayError::CursorUnavailable {
                requested: 5,
                first_available: 6
            })
        ));
        assert!(matches!(
            validate_cursor(dir.path(), Some(RecoveryCursor::after_record(4)), &[]),
            Err(ReplayError::CursorUnavailable {
                requested: 4,
                first_available: 6
            })
        ));
        validate_cursor(dir.path(), Some(RecoveryCursor::after_record(5)), &[]).unwrap();
    }
}
