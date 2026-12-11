//! Standalone embedder for venue_rust_example. The Unix socket is this venue's
//! reliable transport. Live commands and feeds still use the UDP protocol.

use std::error::Error;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::UdpSocket;
use std::num::NonZeroU64;
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use engine::{CommittedLog, Engine, EngineConfig, VenueConfig};
use lightfin_protocol::{MAX_DATAGRAM_LEN, PrivateEventFrame, encode_private_event};
use lightfin_transport::{
    MarketDataPublisher, PrivateDataPublisher, RecoveryCursor, ReplayError, UdpServer,
    UdpServerConfig, replay_private_batch,
};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const PAGE_RECORDS: NonZeroU64 = NonZeroU64::new(16).unwrap();
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);
const IO_TIMEOUT: Duration = Duration::from_secs(2);

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let (Some(dir), Some(socket), None) = (args.next(), args.next(), args.next()) else {
        return Err("usage: venue_recovery DATA_DIR RECOVERY_SOCKET".into());
    };
    let venue = VenueConfig::load(std::path::Path::new("config/venue.example.toml"))?;
    let engine = Engine::open(EngineConfig::new(dir, venue))?;
    let log = engine.committed_log();
    let epoch = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let public = MarketDataPublisher::new(
        UdpSocket::bind("127.0.0.1:0")?,
        "127.0.0.1:9101".parse()?,
        epoch,
    )?;
    let private = PrivateDataPublisher::new(
        UdpSocket::bind("127.0.0.1:0")?,
        "127.0.0.1:9102".parse()?,
        epoch,
    )?;
    let mut server = UdpServer::bind("127.0.0.1:9000", engine, UdpServerConfig::default())?
        .with_market_data(public)
        .with_private_data(private);
    let listener = UnixListener::bind(socket)?;
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            if let Err(error) = stream
                .map_err(Into::into)
                .and_then(|stream| answer(stream, &log))
            {
                eprintln!("recovery request: {error}");
            }
        }
    });

    let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    let mut next_checkpoint = Instant::now() + CHECKPOINT_INTERVAL;
    eprintln!("venue recovery example ready on 127.0.0.1:9000");
    loop {
        let now_millis = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        server.poll(now_millis)?;
        if Instant::now() >= next_checkpoint {
            runtime.block_on(server.checkpoint())?;
            next_checkpoint = Instant::now() + CHECKPOINT_INTERVAL;
        }
        std::thread::sleep(Duration::from_micros(100));
    }
}

fn answer(mut stream: UnixStream, log: &CommittedLog) -> Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut line = String::new();
    BufReader::new(&stream).take(64).read_line(&mut line)?;
    match line.split_whitespace().collect::<Vec<_>>().as_slice() {
        ["replay", sequence] => {
            let cursor = RecoveryCursor::after_record(sequence.parse()?);
            let mut frames = Vec::new();
            let mut frame = [0; MAX_DATAGRAM_LEN];
            let mut encoding = Ok::<(), lightfin_protocol::CodecError>(());
            let page = replay_private_batch(log, cursor, PAGE_RECORDS, |event| {
                encoding = encoding.and_then(|()| {
                    // Replay frames carry only durable coordinates. UDP sequences
                    // are interpreted exclusively by the live feed reader.
                    let len = encode_private_event(
                        &PrivateEventFrame {
                            stream_epoch: 0,
                            packet_sequence: 0,
                            wal_sequence: event.wal_sequence,
                            event_index: event.event_index,
                            event_count: event.event_count,
                            event: event.event,
                        },
                        &mut frame,
                    )?;
                    frames.extend_from_slice(&frame[..len]);
                    Ok(())
                });
            });
            match page {
                Ok(page) => {
                    encoding?;
                    writeln!(
                        stream,
                        "replay {} {} {}",
                        page.through,
                        page.committed_through,
                        frames.len()
                    )?;
                    stream.write_all(&frames)?;
                }
                Err(ReplayError::CursorUnavailable { .. }) => writeln!(stream, "expired")?,
                Err(error) => return Err(error.into()),
            }
        }
        _ => return Err("expected replay request".into()),
    }
    Ok(())
}
