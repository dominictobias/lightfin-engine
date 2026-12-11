use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use lightfin_venue_sdk::{
    Error, PrivateFeed,
    wire::{PrivateEventFrame, decode_private_event, frames},
};

use super::projection::Ledger;

const IO_TIMEOUT: Duration = Duration::from_secs(2);
const FOLLOW_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PAGE_BYTES: usize = 4 << 20;

pub struct Recovery<'a> {
    ledger: &'a Ledger,
    socket: &'a Path,
    cursor: u64,
    partial: Vec<PrivateEventFrame>,
    anchored: bool,
}

impl<'a> Recovery<'a> {
    pub fn new(ledger: &'a Ledger, socket: &'a Path) -> Result<Self> {
        Ok(Self {
            ledger,
            socket,
            cursor: ledger.cursor()?,
            partial: Vec::new(),
            anchored: false,
        })
    }

    pub fn catch_up(&mut self, anchor: u64) -> Result<()> {
        self.partial.clear();
        let mut target = None;
        loop {
            let data = replay_page(self.socket, self.cursor)?;
            ensure!(
                data.head >= anchor
                    && self.cursor <= data.through
                    && data.through <= data.head
                    && (self.cursor < data.through || data.through == data.head),
                "invalid replay range after {} through {} at head {}",
                self.cursor,
                data.through,
                data.head
            );
            let target = *target.get_or_insert(data.head);
            for bytes in frames(&data.events) {
                let frame = decode_private_event(bytes?)?;
                ensure!(
                    frame.stream_epoch == 0 && frame.packet_sequence == 0,
                    "expected replay coordinates"
                );
                ensure!(
                    self.cursor < frame.wal_sequence && frame.wal_sequence <= data.through,
                    "event outside replay page"
                );
                self.apply(frame)?;
            }
            ensure!(
                self.partial.is_empty(),
                "replay page ended inside a private WAL record"
            );
            if self.cursor < data.through {
                self.ledger.apply(data.through, &[])?;
                self.cursor = data.through;
            }
            if self.cursor >= target {
                return Ok(());
            }
        }
    }

    pub fn follow_until(&mut self, feed: &mut PrivateFeed, target: u64) -> Result<()> {
        let deadline = Instant::now() + FOLLOW_TIMEOUT;
        while self.cursor < target {
            ensure!(
                Instant::now() < deadline,
                "timed out waiting for private WAL record {target}"
            );
            match feed.read() {
                Ok((event, gap)) if !self.anchored || gap.is_some() => {
                    self.catch_up(event.wal_sequence)?;
                    self.anchored = true;
                }
                Ok((event, _)) if event.wal_sequence > self.cursor => self.apply(event)?,
                Ok(_) => {}
                Err(Error::Io(error))
                    if matches!(error.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) =>
                {
                    self.catch_up(target)?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn apply(&mut self, frame: PrivateEventFrame) -> Result<()> {
        ensure!(
            frame.event_index as usize == self.partial.len()
                && frame.event_index < frame.event_count,
            "unexpected event index {} at WAL {}",
            frame.event_index,
            frame.wal_sequence
        );
        if let Some(first) = self.partial.first() {
            ensure!(
                frame.wal_sequence == first.wal_sequence && frame.event_count == first.event_count,
                "interrupted private WAL record {}",
                first.wal_sequence
            );
        }
        self.partial.push(frame);
        if frame.event_index + 1 == frame.event_count {
            self.ledger.apply(frame.wal_sequence, &self.partial)?;
            self.cursor = frame.wal_sequence;
            self.partial.clear();
        }
        Ok(())
    }
}

struct Page {
    through: u64,
    head: u64,
    events: Vec<u8>,
}

fn replay_page(socket: &Path, after: u64) -> Result<Page> {
    let mut stream = UnixStream::connect(socket)?;
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    writeln!(stream, "replay {after}")?;
    let mut input = BufReader::new(stream);
    let mut header = String::new();
    (&mut input).take(128).read_line(&mut header)?;
    ensure!(header.ends_with('\n'), "truncated replay header");
    ensure!(
        header != "expired\n",
        "replay cursor expired. Restore a reconciled ledger checkpoint or archive."
    );
    let mut fields = header.split_whitespace();
    ensure!(fields.next() == Some("replay"), "invalid replay response");
    let through = fields.next().context("missing through cursor")?.parse()?;
    let head = fields.next().context("missing replay head")?.parse()?;
    let length: usize = fields.next().context("missing replay length")?.parse()?;
    ensure!(
        length <= MAX_PAGE_BYTES && fields.next().is_none(),
        "invalid replay page length"
    );
    let mut events = vec![0; length];
    input.read_exact(&mut events)?;
    Ok(Page {
        through,
        head,
        events,
    })
}
