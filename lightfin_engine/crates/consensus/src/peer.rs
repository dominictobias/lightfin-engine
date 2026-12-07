//! The TCP peer plane: length-prefixed raft messages between replicas.
//!
//! Connections are unidirectional: every node listens for peers, and every
//! node keeps one persistent, reconnecting dialer per peer that carries its
//! outbound messages. A frame is `[len: u32 LE][prost-encoded eraftpb
//! Message]`; each connection opens with a fixed handshake identifying the
//! sender. Outbound queues are bounded and shed on overflow - raft messages
//! are safe to drop, the protocol retries - and inbound reads happen in
//! dedicated tasks as straight-line `read_exact` loops, never as cancellable
//! branches racing inside a `select!`.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use prost::Message as _;
use raft::prelude::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const HANDSHAKE_MAGIC: u32 = u32::from_le_bytes(*b"LFR1");
// Older replicas cannot apply membership changes from this version.
const PROTOCOL_VERSION: u32 = 2;
const HANDSHAKE_BYTES: usize = 4 + 4 + 8;
/// Matches the WAL's maximum entry size: no legitimate raft message
/// (bounded by `max_size_per_msg`) approaches it.
const MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024;
const RECONNECT_FLOOR: Duration = Duration::from_millis(50);
const RECONNECT_CEILING: Duration = Duration::from_secs(1);
/// Inbound read buffer: one `recv` pulls in many frames.
const READ_BUFFER_BYTES: usize = 256 * 1024;
/// Most queued messages coalesced into a single outbound write.
const WRITE_BATCH: usize = 256;

fn handshake(node_id: u64) -> [u8; HANDSHAKE_BYTES] {
    let mut bytes = [0u8; HANDSHAKE_BYTES];
    bytes[0..4].copy_from_slice(&HANDSHAKE_MAGIC.to_le_bytes());
    bytes[4..8].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
    bytes[8..16].copy_from_slice(&node_id.to_le_bytes());
    bytes
}

/// Accepts peer connections and fans their frames into the driver's inbox.
pub(crate) fn spawn_acceptor(
    listener: TcpListener,
    inbox: mpsc::Sender<Message>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (stream, remote) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(error) => {
                    tracing::warn!(%error, "replication accept failed");
                    continue;
                }
            };
            let inbox = inbox.clone();
            tokio::spawn(async move {
                if let Err(error) = read_peer(stream, inbox).await {
                    tracing::debug!(%remote, %error, "replication peer read loop ended");
                }
            });
        }
    })
}

async fn read_peer(stream: TcpStream, inbox: mpsc::Sender<Message>) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut stream = BufReader::with_capacity(READ_BUFFER_BYTES, stream);
    let mut header = [0u8; HANDSHAKE_BYTES];
    stream.read_exact(&mut header).await?;
    let magic = u32::from_le_bytes(header[0..4].try_into().expect("sliced 4 bytes"));
    let version = u32::from_le_bytes(header[4..8].try_into().expect("sliced 4 bytes"));
    let peer_id = u64::from_le_bytes(header[8..16].try_into().expect("sliced 8 bytes"));
    if magic != HANDSHAKE_MAGIC || version != PROTOCOL_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad replication handshake",
        ));
    }
    tracing::debug!(peer_id, "replication peer connected");

    let mut length_buffer = [0u8; 4];
    let mut frame = Vec::new();
    loop {
        stream.read_exact(&mut length_buffer).await?;
        let length = u32::from_le_bytes(length_buffer);
        if length > MAX_FRAME_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("replication frame of {length} bytes exceeds the maximum"),
            ));
        }
        frame.resize(length as usize, 0);
        stream.read_exact(&mut frame).await?;
        let message = Message::decode(frame.as_slice())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        // Bounded inbox: a slow driver backpressures this peer's reads
        // rather than growing memory.
        if inbox.send(message).await.is_err() {
            return Ok(()); // The driver has shut down.
        }
    }
}

/// Keeps one persistent connection to `address`, draining `outbound` into
/// it, reconnecting with backoff on any failure. While disconnected the
/// bounded channel fills and the driver sheds; stale messages that survive a
/// reconnect are harmless to raft.
pub(crate) fn spawn_dialer(
    self_id: u64,
    peer_id: u64,
    address: SocketAddr,
    mut outbound: mpsc::Receiver<Message>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut backoff = RECONNECT_FLOOR;
        loop {
            match TcpStream::connect(address).await {
                Ok(mut stream) => {
                    backoff = RECONNECT_FLOOR;
                    if write_peer(&mut stream, self_id, &mut outbound)
                        .await
                        .is_none()
                    {
                        return; // The driver dropped the sender: shut down.
                    }
                    tracing::debug!(peer_id, %address, "replication peer connection lost");
                }
                Err(error) => {
                    tracing::trace!(peer_id, %address, %error, "replication dial failed");
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(RECONNECT_CEILING);
        }
    })
}

/// Sends until the connection fails (`Some(())`) or the driver goes away
/// (`None`).
async fn write_peer(
    stream: &mut TcpStream,
    self_id: u64,
    outbound: &mut mpsc::Receiver<Message>,
) -> Option<()> {
    if stream.set_nodelay(true).is_err() {
        return Some(());
    }
    if stream.write_all(&handshake(self_id)).await.is_err() {
        return Some(());
    }
    let mut messages = Vec::with_capacity(WRITE_BATCH);
    let mut buffer = Vec::new();
    loop {
        // Everything already queued goes out in one write: under load the
        // driver emits appends and acks in bursts, and a write per frame was
        // most of the peer plane's CPU.
        if outbound.recv_many(&mut messages, WRITE_BATCH).await == 0 {
            return None;
        }
        buffer.clear();
        for message in messages.drain(..) {
            buffer.extend_from_slice(&(message.encoded_len() as u32).to_le_bytes());
            message
                .encode(&mut buffer)
                .expect("a Vec grows to fit any message");
        }
        if stream.write_all(&buffer).await.is_err() {
            return Some(());
        }
    }
}
