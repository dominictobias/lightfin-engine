use std::path::Path;

use engine::record;
use lightfin_protocol::MarketEvent;
use thiserror::Error;

use crate::{PublishError, visit_public_events};

/// Last public event a consumer applied. Replay emits events strictly after
/// this coordinate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryCursor {
    pub wal_sequence: u64,
    pub event_index: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryEvent {
    pub wal_sequence: u64,
    pub event_index: u32,
    pub event: MarketEvent,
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
    let replay_after = after.and_then(|cursor| cursor.wal_sequence.checked_sub(1));
    let entries = wal::replay_after(dir, replay_after)?;
    if let (Some(cursor), Some((first, _))) = (after, entries.first())
        && *first > cursor.wal_sequence
    {
        return Err(ReplayError::CursorUnavailable {
            requested: cursor.wal_sequence,
            first_available: *first,
        });
    }

    let mut result = ReplayResult {
        records_read: entries.len(),
        events_visited: 0,
    };
    for (wal_sequence, bytes) in entries {
        let record = record::decode(wal_sequence, &bytes)?;
        visit_public_events(&record, |event_index, event| {
            if after.is_none_or(|cursor| {
                wal_sequence > cursor.wal_sequence || event_index > cursor.event_index
            }) {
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
