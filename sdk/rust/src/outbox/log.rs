use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, absolute};
use std::sync::Arc;

use super::{Error, MAX_KEY_LEN, Prepared, check_key};
use crate::wire::{
    MAX_COMMAND_DATAGRAM_LEN, MAX_RESPONSE_FRAME_LEN, Request, Response, decode_request,
    decode_response, frames,
};
use crate::{Batch, MAX_BATCH};

const MAGIC: &[u8; 8] = b"LFOBWAL\x01";
const HEADER_LEN: usize = 12; // Body length, its complement, and CRC32 of the body.
const METADATA_LEN: usize = 9; // Record kind, venue ID and key length.
const MAX_BODY_LEN: usize = METADATA_LEN
    + MAX_KEY_LEN
    + MAX_BATCH
        * if MAX_COMMAND_DATAGRAM_LEN > MAX_RESPONSE_FRAME_LEN {
            MAX_COMMAND_DATAGRAM_LEN
        } else {
            MAX_RESPONSE_FRAME_LEN
        };
const REQUEST: u8 = 1;
const RECEIPT: u8 = 2;

#[derive(Clone, Copy)]
struct Location {
    offset: u64,
    len: usize,
}

#[derive(Clone, Copy)]
struct Operation {
    first: u64,
    count: u64,
    request: Location,
    receipt: Option<Location>,
}

struct Venue {
    next: u64,
    pending: Option<Arc<str>>,
    operations: HashMap<Arc<str>, Operation>,
}

impl Default for Venue {
    fn default() -> Self {
        Self {
            next: 1,
            pending: None,
            operations: HashMap::new(),
        }
    }
}

pub(super) struct Log {
    file: File,
    end: u64,
    venues: HashMap<u32, Venue>,
    record: Vec<u8>,
    failed: bool,
}

impl Log {
    pub(super) fn open(path: &Path) -> Result<Self, Error> {
        let path = absolute(path)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&path)?;
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => Error::AlreadyOpen,
            TryLockError::Error(error) => Error::File(error),
        })?;

        let size = file.metadata()?.len();
        let mut reader = BufReader::new(&mut file);
        let mut venues = HashMap::new();
        let mut record = Vec::new();
        let end = if size < MAGIC.len() as u64 {
            let mut prefix = [0; MAGIC.len()];
            reader.read_exact(&mut prefix[..size as usize])?;
            if !MAGIC.starts_with(&prefix[..size as usize]) {
                return Err(Error::WrongLog);
            }
            MAGIC.len() as u64
        } else {
            let mut magic = [0; MAGIC.len()];
            reader.read_exact(&mut magic)?;
            if &magic != MAGIC {
                return Err(Error::WrongLog);
            }
            let mut offset = MAGIC.len() as u64;
            while size - offset >= HEADER_LEN as u64 {
                let mut header = [0; HEADER_LEN];
                reader.read_exact(&mut header)?;
                let len = word(&header[..4]);
                if word(&header[4..8]) != !len
                    || !(METADATA_LEN + 2..=MAX_BODY_LEN).contains(&(len as usize))
                {
                    return Err(Error::Corrupt(offset));
                }
                let next = offset + HEADER_LEN as u64 + u64::from(len);
                if next > size {
                    break;
                }
                record.resize(len as usize, 0);
                reader.read_exact(&mut record)?;
                if crc32fast::hash(&record) != word(&header[8..]) {
                    return Err(Error::Corrupt(offset));
                }
                replay(&mut venues, &record, offset).ok_or(Error::Corrupt(offset))?;
                offset = next;
            }
            offset
        };

        if size < MAGIC.len() as u64 {
            file.rewind()?;
            file.write_all(MAGIC)?;
        } else if end != size {
            file.set_len(end)?;
        }
        // A prior process may have crashed after writing a full record and
        // before syncing it. Force the recovered prefix before acting on it.
        file.sync_all()?;
        #[cfg(unix)]
        File::open(
            path.canonicalize()?
                .parent()
                .expect("absolute log file path"),
        )?
        .sync_all()?;

        Ok(Self {
            file,
            end,
            venues,
            record,
            failed: false,
        })
    }

    pub(super) fn failed(&self) -> bool {
        self.failed
    }

    pub(super) fn prepare(
        &mut self,
        venue_id: u32,
        key: &str,
        commands: &[Request],
    ) -> Result<Prepared, Error> {
        let venue = self.venues.get(&venue_id);
        let prior = venue.and_then(|venue| venue.operations.get(key)).copied();
        if prior.is_none()
            && let Some(pending) = venue.and_then(|venue| venue.pending.as_ref())
        {
            return Err(Error::PendingOperation {
                key: pending.to_string(),
            });
        }
        let first = prior.map_or_else(|| venue.map_or(1, |venue| venue.next), |op| op.first);
        if commands.is_empty() {
            return Err(crate::Error::InvalidBatch("empty batch").into());
        }
        let mut batch = Batch::new(venue_id, first);
        for &command in commands {
            batch.push(command)?;
        }
        let data = batch.into_bytes();
        if let Some(operation) = prior {
            if data != self.read(operation.request)? {
                return Err(Error::OperationConflict);
            }
            return match operation.receipt {
                Some(receipt) => Ok(Prepared::Completed(self.read(receipt)?)),
                None => Ok(Prepared::Pending(data)),
            };
        }
        let request = self.append(REQUEST, venue_id, key, &data)?;
        let venue = self.venues.entry(venue_id).or_default();
        insert_request(venue, Arc::from(key), first, commands.len() as u64, request);
        Ok(Prepared::Pending(data))
    }

    pub(super) fn pending(&mut self, venue_id: u32) -> Result<Option<(String, Vec<u8>)>, Error> {
        let Some(venue) = self.venues.get(&venue_id) else {
            return Ok(None);
        };
        let Some(key) = &venue.pending else {
            return Ok(None);
        };
        let location = venue.operations[key].request;
        let key = key.to_string();
        Ok(Some((key, self.read(location)?)))
    }

    pub(super) fn receipt(&mut self, venue_id: u32, key: &str) -> Result<Option<Vec<u8>>, Error> {
        self.venues
            .get(&venue_id)
            .and_then(|venue| venue.operations.get(key))
            .and_then(|operation| operation.receipt)
            .map(|location| self.read(location))
            .transpose()
    }

    pub(super) fn complete(
        &mut self,
        venue_id: u32,
        key: &str,
        replies: &[u8],
    ) -> Result<Option<Vec<u8>>, Error> {
        let operation = self
            .venues
            .get(&venue_id)
            .and_then(|venue| venue.operations.get(key))
            .copied()
            .ok_or(Error::MissingOperation)?;
        if let Some(saved) = operation.receipt {
            return Ok(Some(self.read(saved)?));
        }
        if !valid_receipts(venue_id, operation, replies) {
            return Err(Error::InvalidReceipts);
        }
        let location = self.append(RECEIPT, venue_id, key, replies)?;
        apply_receipt(
            self.venues.get_mut(&venue_id).expect("operation exists"),
            key,
            location,
        );
        Ok(None)
    }

    fn read(&mut self, location: Location) -> Result<Vec<u8>, Error> {
        let mut data = vec![0; location.len];
        self.file.seek(SeekFrom::Start(location.offset))?;
        self.file.read_exact(&mut data)?;
        Ok(data)
    }

    fn append(
        &mut self,
        kind: u8,
        venue_id: u32,
        key: &str,
        data: &[u8],
    ) -> Result<Location, Error> {
        let len = (METADATA_LEN + key.len() + data.len()) as u32;
        self.record.clear();
        self.record.resize(HEADER_LEN, 0);
        self.record.push(kind);
        self.record.extend_from_slice(&venue_id.to_le_bytes());
        self.record
            .extend_from_slice(&(key.len() as u32).to_le_bytes());
        self.record.extend_from_slice(key.as_bytes());
        self.record.extend_from_slice(data);
        let crc = crc32fast::hash(&self.record[HEADER_LEN..]);
        self.record[..4].copy_from_slice(&len.to_le_bytes());
        self.record[4..8].copy_from_slice(&(!len).to_le_bytes());
        self.record[8..12].copy_from_slice(&crc.to_le_bytes());

        self.failed = true;
        self.file.seek(SeekFrom::Start(self.end))?;
        self.file.write_all(&self.record)?;
        self.file.sync_data()?;
        self.failed = false;
        self.end += self.record.len() as u64;
        Ok(Location {
            offset: self.end - data.len() as u64,
            len: data.len(),
        })
    }
}

fn replay(venues: &mut HashMap<u32, Venue>, record: &[u8], offset: u64) -> Option<()> {
    let kind = record[0];
    let venue_id = word(&record[1..5]);
    let key_len = word(&record[5..9]) as usize;
    let (key, data) = record[METADATA_LEN..].split_at_checked(key_len)?;
    let key = str::from_utf8(key).ok()?;
    check_key(venue_id, key).ok()?;
    let location = Location {
        offset: offset + (HEADER_LEN + METADATA_LEN + key_len) as u64,
        len: data.len(),
    };
    let venue = venues.entry(venue_id).or_default();
    match kind {
        REQUEST if venue.pending.is_none() && !venue.operations.contains_key(key) => {
            let first = venue.next;
            let count = request_count(venue_id, first, data)?;
            insert_request(venue, Arc::from(key), first, count, location);
        }
        RECEIPT if venue.pending.as_deref() == Some(key) => {
            if !valid_receipts(venue_id, venue.operations[key], data) {
                return None;
            }
            apply_receipt(venue, key, location);
        }
        _ => return None,
    }
    Some(())
}

fn insert_request(venue: &mut Venue, key: Arc<str>, first: u64, count: u64, request: Location) {
    venue.pending = Some(Arc::clone(&key));
    venue.operations.insert(
        key,
        Operation {
            first,
            count,
            request,
            receipt: None,
        },
    );
}

fn apply_receipt(venue: &mut Venue, key: &str, receipt: Location) {
    let operation = venue.operations.get_mut(key).expect("operation exists");
    operation.receipt = Some(receipt);
    venue.next = operation.first + operation.count;
    venue.pending = None;
}

fn request_count(venue: u32, first: u64, data: &[u8]) -> Option<u64> {
    let mut count = 0;
    for frame in frames(data) {
        let command = decode_request(frame.ok()?).ok()?;
        let sequence = first.checked_add(count)?;
        if command.venue_id != venue
            || command.sequence != sequence
            || sequence == u64::MAX
            || command.message == Request::Health
            || count == MAX_BATCH as u64
        {
            return None;
        }
        count += 1;
    }
    (count != 0).then_some(count)
}

fn valid_receipts(venue: u32, operation: Operation, data: &[u8]) -> bool {
    if data.len() > MAX_BATCH * MAX_RESPONSE_FRAME_LEN {
        return false;
    }
    let mut count = 0;
    for frame in frames(data) {
        let Ok(reply) = frame.and_then(decode_response) else {
            return false;
        };
        if count == operation.count
            || reply.venue_id != venue
            || reply.sequence != operation.first + count
            || !matches!(reply.message, Response::Committed { wal_sequence, .. } if wal_sequence != 0)
        {
            return false;
        }
        count += 1;
    }
    count == operation.count
}

fn word(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("four-byte field"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{CancelOrder, Frame, Outcome, encode_response};
    use std::fs;

    const VENUE: u32 = 7;

    const COMMANDS: [Request; 1] = [Request::Cancel(CancelOrder {
        order_sequence: 42,
        account_id: 1,
    })];

    fn reply() -> Vec<u8> {
        let mut data = [0; MAX_RESPONSE_FRAME_LEN];
        let len = encode_response(
            &Frame {
                venue_id: VENUE,
                sequence: 1,
                message: Response::Committed {
                    wal_sequence: 1,
                    outcome: Outcome::Cancelled {
                        order_sequence: 42,
                        cancelled_quantity: 1,
                    },
                },
            },
            &mut data,
        )
        .unwrap();
        data[..len].to_vec()
    }

    #[test]
    fn truncated_tail_keeps_the_request_pending() {
        use super::super::Outbox;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("commands.wal");
        let replies = reply();
        let log = Outbox::open(&path).unwrap();
        let Prepared::Pending(request) =
            log.log().unwrap().prepare(VENUE, "one", &COMMANDS).unwrap()
        else {
            panic!("expected a new pending request");
        };
        assert!(matches!(Outbox::open(&path), Err(Error::AlreadyOpen)));
        let request_end = fs::metadata(&path).unwrap().len();
        assert!(matches!(
            log.log().unwrap().complete(VENUE, "one", &replies),
            Ok(None)
        ));
        drop(log);

        let complete = fs::read(&path).unwrap();
        for end in [request_end + 1, complete.len() as u64 - 1] {
            fs::write(&path, &complete[..end as usize]).unwrap();
            let log = Outbox::open(&path).unwrap();
            assert_eq!(fs::metadata(&path).unwrap().len(), request_end);
            assert_eq!(
                log.log().unwrap().pending(VENUE).unwrap(),
                Some(("one".into(), request.clone()))
            );
            assert!(matches!(
                log.log().unwrap().complete(VENUE, "one", &replies),
                Ok(None)
            ));
            assert!(
                matches!(log.log().unwrap().prepare(VENUE, "one", &COMMANDS), Ok(Prepared::Completed(saved)) if saved == replies)
            );
        }
    }

    #[test]
    fn a_bad_checksum_fails_closed_even_on_the_final_record() {
        use super::super::Outbox;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("commands.wal");
        let log = Outbox::open(&path).unwrap();
        assert!(matches!(
            log.log().unwrap().prepare(VENUE, "one", &COMMANDS),
            Ok(Prepared::Pending(_))
        ));
        drop(log);
        let mut data = fs::read(&path).unwrap();
        *data.last_mut().unwrap() ^= 1;
        fs::write(&path, &data).unwrap();
        assert!(
            matches!(Outbox::open(&path), Err(Error::Corrupt(offset)) if offset == MAGIC.len() as u64)
        );
        assert_eq!(fs::read(path).unwrap(), data);
    }
}
