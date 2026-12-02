use std::net::{SocketAddr, UdpSocket};

use lightfin_protocol::MAX_PACKED_DATAGRAM_LEN;

use crate::udp::{self, SendBatch};

#[derive(Clone)]
struct Datagram {
    bytes: [u8; MAX_PACKED_DATAGRAM_LEN],
    len: usize,
    frames: u64,
}

/// Packs length-prefixed feed frames in sequence order and sends the
/// datagrams before sending their corresponding command acknowledgements.
pub(crate) struct FeedBatch<const FRAME_MAX: usize> {
    sender: SendBatch,
    datagrams: Box<[Datagram]>,
    sealed: usize,
}

impl<const FRAME_MAX: usize> FeedBatch<FRAME_MAX> {
    pub(crate) fn new() -> Self {
        Self {
            sender: SendBatch::new(),
            datagrams: vec![
                Datagram {
                    bytes: [0; MAX_PACKED_DATAGRAM_LEN],
                    len: 0,
                    frames: 0,
                };
                udp::BATCH
            ]
            .into_boxed_slice(),
            sealed: 0,
        }
    }

    /// Returns true when the publisher must flush before queuing another frame.
    pub(crate) fn queue(&mut self, encode: impl FnOnce(&mut [u8]) -> usize) -> bool {
        let datagram = &mut self.datagrams[self.sealed];
        datagram.len += encode(&mut datagram.bytes[datagram.len..]);
        datagram.frames += 1;
        if MAX_PACKED_DATAGRAM_LEN - datagram.len < FRAME_MAX {
            self.sealed += 1;
        }
        self.sealed == self.datagrams.len()
    }

    pub(crate) fn flush(&mut self, socket: &UdpSocket, destination: SocketAddr) -> (u64, u64) {
        let count = self.sealed
            + usize::from(
                self.datagrams
                    .get(self.sealed)
                    .is_some_and(|datagram| datagram.frames != 0),
            );
        if count == 0 {
            return (0, 0);
        }

        let mut batch = [(&[][..], udp::UNSPECIFIED); udp::BATCH];
        let datagrams = &mut self.datagrams[..count];
        for (slot, datagram) in batch.iter_mut().zip(datagrams.iter()) {
            *slot = (&datagram.bytes[..datagram.len], destination);
        }

        let mut processed = 0;
        let mut sent = 0;
        let mut dropped = 0;
        while processed < count {
            match self.sender.send(socket, &batch[processed..count]) {
                Ok(count) if count > 0 => {
                    for datagram in &datagrams[processed..processed + count] {
                        sent += datagram.frames;
                    }
                    processed += count;
                }
                _ => {
                    dropped += datagrams[processed].frames;
                    processed += 1;
                }
            }
        }
        for datagram in datagrams {
            datagram.len = 0;
            datagram.frames = 0;
        }
        self.sealed = 0;
        (sent, dropped)
    }
}
