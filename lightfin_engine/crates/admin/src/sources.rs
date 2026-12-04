use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use lightfin_protocol as wire;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use tokio::net::UdpSocket;

use crate::{Counter, markets::Catalog};

const PROBE_TIMEOUT: Duration = Duration::from_millis(400);
const MAX_REPORT_BYTES: u64 = 16 * 1024;
const MAX_CATALOG_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Copy, Serialize)]
pub(crate) struct Checkpoint {
    pub sequence: Counter,
    pub published_at_ms: u64,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct VoterReading {
    pub health: Option<wire::EngineHealth>,
    pub checkpoint: Option<Checkpoint>,
}

#[derive(Deserialize)]
struct JournalEntry {
    #[serde(rename = "__REALTIME_TIMESTAMP")]
    realtime_micros: String,
    #[serde(rename = "MESSAGE")]
    message: JournalMessage,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum JournalMessage {
    Text(String),
    Bytes(Vec<u8>),
}

#[derive(Clone, Copy, Deserialize)]
pub(crate) struct ProjectionReport {
    pub cursor: u64,
    pub replay_floor: Option<u64>,
    pub reported_at_ms: u64,
}

pub(crate) async fn read_voter(address: SocketAddr, sequence: u64, log: &Path) -> VoterReading {
    let (health, entry) = tokio::join!(
        tokio::time::timeout(PROBE_TIMEOUT, probe(address, sequence)),
        read_file::<JournalEntry>(log, MAX_REPORT_BYTES),
    );
    VoterReading {
        health: health.ok().flatten(),
        checkpoint: entry.and_then(checkpoint),
    }
}

async fn probe(address: SocketAddr, sequence: u64) -> Option<wire::EngineHealth> {
    let bind = if address.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let socket = UdpSocket::bind(bind).await.ok()?;
    socket.connect(address).await.ok()?;
    let venue_id = 0;
    let mut request = [0; wire::MAX_COMMAND_DATAGRAM_LEN];
    let written = wire::encode_request(
        &wire::Frame {
            venue_id,
            sequence,
            message: wire::Request::Health,
        },
        &mut request,
    )
    .ok()?;
    socket.send(&request[..written]).await.ok()?;
    let mut reply = [0; wire::MAX_DATAGRAM_LEN + 1];
    let received = socket.recv(&mut reply).await.ok()?;
    let frame = wire::decode_response(&reply[..received]).ok()?;
    match frame.message {
        wire::Response::Health(health)
            if frame.venue_id == venue_id && frame.sequence == sequence =>
        {
            Some(health)
        }
        _ => None,
    }
}

pub(crate) async fn read_projection(path: &Path) -> Option<ProjectionReport> {
    read_file(path, MAX_REPORT_BYTES).await
}

pub(crate) async fn read_catalog(path: Option<&Path>) -> Option<Catalog> {
    let report: Catalog = read_file(path?, MAX_CATALOG_BYTES).await?;
    // Small clock offsets are fine; a future timestamp must not pin the cache.
    (report.reported_at_ms <= crate::unix_ms() + 1_000).then_some(report)
}

async fn read_file<T: serde::de::DeserializeOwned>(path: &Path, max_bytes: u64) -> Option<T> {
    if !tokio::fs::metadata(path).await.ok()?.is_file() {
        return None;
    }
    let file = tokio::fs::File::open(path).await.ok()?;
    let mut bytes = Vec::new();
    file.take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    if bytes.len() as u64 > max_bytes {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

fn checkpoint(entry: JournalEntry) -> Option<Checkpoint> {
    let message = match entry.message {
        JournalMessage::Text(message) => message,
        JournalMessage::Bytes(bytes) => String::from_utf8(bytes).ok()?,
    };
    // Tracing adds SGR escapes around fields when colors are enabled.
    let mut parts = message.split('\x1b');
    let mut plain = parts.next()?.to_owned();
    for part in parts {
        let (_, text) = part.strip_prefix('[')?.split_once('m')?;
        plain.push_str(text);
    }
    let (_, fields) = plain.split_once("committed checkpoint published ")?;
    let index = fields
        .split_whitespace()
        .find_map(|field| field.strip_prefix("index="))?;
    let sequence = index.parse().ok()?;
    let published_at_ms = entry.realtime_micros.parse::<u64>().ok()? / 1_000;
    Some(Checkpoint {
        sequence: Counter(sequence),
        published_at_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_reads_the_original_install_time_from_a_colorized_journal_entry() {
        let line = "INFO lightfin_consensus: committed checkpoint published \x1b[3mindex\x1b[0m\x1b[2m=\x1b[0m42 barrier_micros=9";
        let journal = serde_json::json!({
            "__REALTIME_TIMESTAMP": "1796306400123456",
            "MESSAGE": line.as_bytes(),
        });
        let checkpoint = checkpoint(serde_json::from_value(journal).unwrap()).unwrap();
        assert_eq!(checkpoint.sequence.0, 42);
        assert_eq!(checkpoint.published_at_ms, 1796306400123);
    }

    #[test]
    fn checkpoint_ignores_old_log_events_that_also_described_no_op_attempts() {
        let entry = JournalEntry {
            realtime_micros: "1796306400123456".into(),
            message: JournalMessage::Text(
                "INFO consensus checkpoint installed index=42 micros=0".into(),
            ),
        };
        assert!(checkpoint(entry).is_none());
    }
}
