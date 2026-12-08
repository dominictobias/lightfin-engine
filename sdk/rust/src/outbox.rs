//! Durable command log for venue gateways, backed by SQLite.

use std::fs::OpenOptions;
use std::path::{Path, absolute};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior, params};

use crate::wire::{MAX_RESPONSE_FRAME_LEN, Request, decode_response, encode_response, frames};
use crate::{Batch, Client, Reply};

const APPLICATION_ID: i32 = 0x4c46_4f42; // LFOB
const SCHEMA_VERSION: i32 = 1;
const SCHEMA: &str = "
    CREATE TABLE cursors (
        venue_id INTEGER PRIMARY KEY,
        next_sequence BLOB NOT NULL CHECK (length(next_sequence) = 8)
    ) STRICT;
    CREATE TABLE operations (
        venue_id INTEGER NOT NULL,
        operation_key TEXT NOT NULL,
        first_sequence BLOB NOT NULL CHECK (length(first_sequence) = 8),
        commands BLOB NOT NULL,
        replies BLOB,
        PRIMARY KEY (venue_id, operation_key)
    ) STRICT, WITHOUT ROWID;
    CREATE UNIQUE INDEX pending_operation ON operations (venue_id) WHERE replies IS NULL;
";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Sdk(#[from] crate::Error),
    #[error(transparent)]
    Database(#[from] rusqlite::Error),
    #[error(transparent)]
    File(#[from] std::io::Error),
    #[error("unrecognized command log database application or schema version")]
    WrongDatabase,
    #[error("a nonzero venue ID and a nonempty operation key are required")]
    InvalidOperation,
    #[error("operation key reused with different commands")]
    OperationConflict,
    #[error("operation {key:?} is pending; recover it before submitting another operation")]
    PendingOperation { key: String },
}

/// A durable command log for one engine deployment. Each venue ID starts at sequence one.
/// Completed receipts and their operation keys are retained in the database.
pub struct Outbox {
    db: Connection,
}

impl Outbox {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = absolute(path)?;
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        db.busy_timeout(Duration::from_secs(1))?;
        db.execute_batch("PRAGMA synchronous = EXTRA; PRAGMA fullfsync = ON;")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let application: i32 = tx.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if (application, version) != (APPLICATION_ID, SCHEMA_VERSION) {
            let objects: i64 =
                tx.query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))?;
            if (application, version) != (0, 0) || objects != 0 {
                return Err(Error::WrongDatabase);
            }
            tx.execute_batch(SCHEMA)?;
            tx.pragma_update(None, "application_id", APPLICATION_ID)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        tx.commit()?;
        Ok(Self { db })
    }

    /// Persists the exact batch before its first send. Reuse the stable key
    /// with identical commands to resume a pending operation or retrieve
    /// its saved results, including after a restart. The timeout applies
    /// to the network exchange.
    pub fn submit(
        &mut self,
        client: &mut Client,
        venue_id: u32,
        key: &str,
        commands: &[Request],
        timeout: Duration,
    ) -> Result<Vec<Reply>, Error> {
        if venue_id == 0 || key.is_empty() {
            return Err(Error::InvalidOperation);
        }
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let prior = tx
            .query_row(
                "SELECT first_sequence, commands, replies FROM operations
             WHERE venue_id = ?1 AND operation_key = ?2",
                params![venue_id, key],
                |row| {
                    Ok((
                        row.get::<_, [u8; 8]>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, Option<Vec<u8>>>(2)?,
                    ))
                },
            )
            .optional()?;
        if let Some((first, data, replies)) = prior {
            if encode(venue_id, u64::from_be_bytes(first), commands)? != data {
                return Err(Error::OperationConflict);
            }
            tx.commit()?;
            return match replies {
                Some(replies) => decode(&replies),
                None => self.deliver(client, venue_id, key, &data, timeout),
            };
        }

        if let Some(pending) = pending_key(&tx, venue_id)? {
            return Err(Error::PendingOperation { key: pending });
        }
        let first = tx
            .query_row(
                "SELECT next_sequence FROM cursors WHERE venue_id = ?1",
                [venue_id],
                |row| row.get::<_, [u8; 8]>(0),
            )
            .optional()?
            .unwrap_or_else(|| 1_u64.to_be_bytes());
        let data = encode(venue_id, u64::from_be_bytes(first), commands)?;
        tx.execute(
            "INSERT INTO operations (venue_id, operation_key, first_sequence, commands)
             VALUES (?1, ?2, ?3, ?4)",
            params![venue_id, key, first, data],
        )?;
        tx.commit()?;
        self.deliver(client, venue_id, key, &data, timeout)
    }

    /// Resends the exact persisted batch for a venue's pending operation.
    /// Returns its key and committed outcomes, or `None` if there is no work.
    pub fn recover(
        &mut self,
        client: &mut Client,
        venue_id: u32,
        timeout: Duration,
    ) -> Result<Option<(String, Vec<Reply>)>, Error> {
        if venue_id == 0 {
            return Err(Error::InvalidOperation);
        }
        let pending = self
            .db
            .query_row(
                "SELECT operation_key, commands FROM operations
             WHERE venue_id = ?1 AND replies IS NULL",
                [venue_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
            )
            .optional()?;
        pending
            .map(|(key, data)| {
                let replies = self.deliver(client, venue_id, &key, &data, timeout)?;
                Ok((key, replies))
            })
            .transpose()
    }

    fn deliver(
        &mut self,
        client: &mut Client,
        venue_id: u32,
        key: &str,
        data: &[u8],
        timeout: Duration,
    ) -> Result<Vec<Reply>, Error> {
        let replies = match client.exchange(data, timeout) {
            Ok(replies) => replies,
            Err(error) => {
                // Another caller may have completed this operation while we waited.
                return match receipt(&self.db, venue_id, key)? {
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
        let next = replies.last().expect("nonempty committed batch").sequence + 1;

        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(saved) = receipt(&tx, venue_id, key)? {
            return decode(&saved);
        }
        tx.execute(
            "UPDATE operations SET replies = ?3 WHERE venue_id = ?1 AND operation_key = ?2",
            params![venue_id, key, packed],
        )?;
        tx.execute(
            "INSERT INTO cursors VALUES (?1, ?2)
             ON CONFLICT (venue_id) DO UPDATE SET next_sequence = excluded.next_sequence",
            params![venue_id, next.to_be_bytes()],
        )?;
        tx.commit()?;
        Ok(replies)
    }
}

fn pending_key(db: &Connection, venue_id: u32) -> rusqlite::Result<Option<String>> {
    db.query_row(
        "SELECT operation_key FROM operations WHERE venue_id = ?1 AND replies IS NULL",
        [venue_id],
        |row| row.get(0),
    )
    .optional()
}

fn receipt(db: &Connection, venue_id: u32, key: &str) -> rusqlite::Result<Option<Vec<u8>>> {
    db.query_row(
        "SELECT replies FROM operations WHERE venue_id = ?1 AND operation_key = ?2",
        params![venue_id, key],
        |row| row.get(0),
    )
}

fn encode(venue_id: u32, first: u64, commands: &[Request]) -> Result<Vec<u8>, Error> {
    if commands.is_empty() {
        return Err(crate::Error::InvalidBatch("empty batch").into());
    }
    let mut batch = Batch::new(venue_id, first);
    for &command in commands {
        batch.push(command)?;
    }
    Ok(batch.into_bytes())
}

fn decode(bytes: &[u8]) -> Result<Vec<Reply>, Error> {
    frames(bytes)
        .map(|frame| frame.and_then(decode_response))
        .collect::<Result<_, crate::wire::CodecError>>()
        .map_err(|error| crate::Error::from(error).into())
}
