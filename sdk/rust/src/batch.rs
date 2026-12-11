use crate::Error;
use crate::wire::{Frame, MAX_COMMAND_DATAGRAM_LEN, Request, encode_request};

/// Maximum number of commands in one in-flight exchange.
pub const MAX_BATCH: usize = 1024;

/// A contiguous batch of sequenced commands for one gateway.
///
/// Start with the next sequence from your durable command store and persist
/// [`Self::as_bytes`] before sending. Retransmissions use those same bytes.
#[derive(Debug)]
pub struct Batch {
    venue_id: u32,
    next: u64,
    len: usize,
    bytes: Vec<u8>,
}

impl Batch {
    pub fn new(venue_id: u32, first_sequence: u64) -> Self {
        Self {
            venue_id,
            next: first_sequence,
            len: 0,
            bytes: Vec::new(),
        }
    }

    /// Appends a trading or market administration command. A failed append
    /// leaves the bytes and next sequence unchanged.
    pub fn push(&mut self, command: Request) -> Result<(), Error> {
        if self.venue_id == 0 || self.next == 0 || self.next == u64::MAX {
            return Err(Error::InvalidBatch("invalid venue ID or command sequence"));
        }
        if self.len == MAX_BATCH {
            return Err(Error::InvalidBatch("too many commands"));
        }
        if command == Request::Health {
            return Err(Error::InvalidBatch("health requests are unsequenced"));
        }

        let start = self.bytes.len();
        self.bytes.resize(start + MAX_COMMAND_DATAGRAM_LEN, 0);
        let encoded = encode_request(
            &Frame {
                venue_id: self.venue_id,
                sequence: self.next,
                message: command,
            },
            &mut self.bytes[start..],
        );
        self.bytes.truncate(start + encoded.unwrap_or_default());
        encoded?;
        self.next += 1;
        self.len += 1;
        Ok(())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Clears the batch for the same venue and reuses its allocated storage.
    pub fn reset(&mut self, first_sequence: u64) {
        self.next = first_sequence;
        self.len = 0;
        self.bytes.clear();
    }
}
