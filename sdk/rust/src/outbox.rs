//! Durable command log for venue gateways, backed by an append-only WAL.

mod log;

use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::wire::{MAX_RESPONSE_FRAME_LEN, Request, decode_response, encode_response, frames};
use crate::{Client, Reply};

use log::Log;

/// Maximum UTF-8 byte length of a venue-defined operation key.
pub const MAX_KEY_LEN: usize = 32_768;

/// A command-log, operation-key, or delivery failure.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Sdk(#[from] crate::Error),
    #[error(transparent)]
    File(#[from] io::Error),
    #[error("unrecognized command log format or version")]
    WrongLog,
    #[error("command log is already open for writing")]
    AlreadyOpen,
    #[error("corrupt command log at byte {0}")]
    Corrupt(u64),
    #[error("command log must be reopened after a write failure")]
    ReopenRequired,
    #[error("a nonzero venue ID and an operation key of 1 to {MAX_KEY_LEN} bytes are required")]
    InvalidOperation,
    #[error("operation key reused with different commands")]
    OperationConflict,
    #[error("operation {key:?} is pending; recover it before submitting another operation")]
    PendingOperation { key: String },
    #[error("operation has no pending or completed record")]
    MissingOperation,
    #[error("receipts must contain one committed reply per command in request order")]
    InvalidReceipts,
}

enum Prepared {
    Pending(Vec<u8>),
    Completed(Vec<u8>),
}

/// A durable command log for one engine deployment. Share clones of one open
/// handle among workers. Each venue starts at sequence one and has one pending
/// operation. The WAL retains all completed operation keys and receipts.
#[derive(Clone)]
pub struct Outbox {
    log: Arc<Mutex<Log>>,
}

impl Outbox {
    /// Opens or creates a command log and acquires its exclusive writer lock.
    /// Reuse this log with the same engine history across gateway restarts.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Ok(Self {
            log: Arc::new(Mutex::new(Log::open(path.as_ref())?)),
        })
    }

    /// Persists the exact batch before its first send. Reuse a stable key with
    /// identical commands to retry or retrieve its stored receipts.
    pub fn submit(
        &self,
        client: &mut Client,
        venue_id: u32,
        key: &str,
        commands: &[Request],
        timeout: Duration,
    ) -> Result<Vec<Reply>, Error> {
        check_key(venue_id, key)?;
        let prepared = self.log()?.prepare(venue_id, key, commands)?;
        match prepared {
            Prepared::Pending(data) => self.deliver(client, venue_id, key, &data, timeout),
            Prepared::Completed(data) => decode(&data),
        }
    }

    /// Resends the exact persisted batch for a venue's pending operation.
    pub fn recover(
        &self,
        client: &mut Client,
        venue_id: u32,
        timeout: Duration,
    ) -> Result<Option<(String, Vec<Reply>)>, Error> {
        if venue_id == 0 {
            return Err(Error::InvalidOperation);
        }
        let pending = self.log()?.pending(venue_id)?;
        pending
            .map(|(key, data)| {
                let replies = self.deliver(client, venue_id, &key, &data, timeout)?;
                Ok((key, replies))
            })
            .transpose()
    }

    fn log(&self) -> Result<MutexGuard<'_, Log>, Error> {
        let log = self.log.lock().map_err(|_| Error::ReopenRequired)?;
        if log.failed() {
            return Err(Error::ReopenRequired);
        }
        Ok(log)
    }

    fn deliver(
        &self,
        client: &mut Client,
        venue_id: u32,
        key: &str,
        data: &[u8],
        timeout: Duration,
    ) -> Result<Vec<Reply>, Error> {
        let replies = match client.exchange(data, timeout) {
            Ok(replies) => replies,
            Err(error) => {
                return match self.log()?.receipt(venue_id, key)? {
                    Some(saved) => decode(&saved),
                    None => Err(error.into()),
                };
            }
        };
        let mut packed = Vec::with_capacity(replies.len() * MAX_RESPONSE_FRAME_LEN);
        let mut frame = [0; MAX_RESPONSE_FRAME_LEN];
        for reply in &replies {
            let len = encode_response(reply, &mut frame).map_err(crate::Error::from)?;
            packed.extend_from_slice(&frame[..len]);
        }
        match self.log()?.complete(venue_id, key, &packed)? {
            Some(saved) => decode(&saved),
            None => Ok(replies),
        }
    }
}

fn check_key(venue_id: u32, key: &str) -> Result<(), Error> {
    if venue_id == 0 || key.is_empty() || key.len() > MAX_KEY_LEN {
        return Err(Error::InvalidOperation);
    }
    Ok(())
}

fn decode(bytes: &[u8]) -> Result<Vec<Reply>, Error> {
    frames(bytes)
        .map(|frame| frame.and_then(decode_response))
        .collect::<Result<_, _>>()
        .map_err(|error| crate::Error::from(error).into())
}
