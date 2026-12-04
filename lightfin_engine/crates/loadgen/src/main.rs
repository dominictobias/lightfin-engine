//! `lightfin-loadgen` — a UDP command-plane load generator.
//!
//! It speaks the trusted-gateway wire protocol (`lightfin-protocol`) directly:
//! it funds two accounts, then drives an alternating maker/taker limit-order
//! workload (each taker exactly fills the resting maker, so the book stays
//! tiny and every command exercises match + settle) against a node's command
//! plane, following `NotLeader` redirects. With `--book-config` it seeds deep
//! two-sided books and runs a mix of cancels, fills, and resting orders across
//! all configured markets. It measures **committed**
//! throughput and send->commit latency — i.e. the quorum round trip that is the
//! binding constraint once the matching path is off the critical path.
//!
//! Run it on the leader host against the leader's command bind address.
//! Command ingress stays on the host while replication crosses the LAN to
//! the followers. See `docs/ec2-cluster.md`.
//!
//! The defaults match market 1 (BTC-USD) of `config/venue.example.toml`. If you
//! deploy a different venue config, pass `--market-id/--base-asset/--quote-asset`
//! and a `--price`/`--quantity` within that market's limits.

use std::net::{SocketAddr, UdpSocket};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail, ensure};
use clap::Parser;
use engine::{VenueConfig, parse_scaled};
use lightfin_protocol as wire;
use lightfin_transport::udp;

mod books;

use books::Books;

#[derive(Debug, Parser)]
#[command(name = "lightfin-loadgen", about)]
struct Args {
    /// Node command-plane address to start against. `NotLeader` redirects are
    /// followed, so any node works. Prefer the leader's bound command address.
    #[arg(long, default_value = "127.0.0.1:9000")]
    target: SocketAddr,

    /// All nodes' command addresses (comma-separated). Used to rediscover the
    /// leader on a `NotLeader { leader: None }` or a failover. Optional.
    #[arg(long, value_delimiter = ',')]
    peers: Vec<SocketAddr>,

    /// Venue id for the command sequence chain and order ids.
    #[arg(long, default_value_t = 1)]
    venue_id: u32,

    /// Market to trade. Must exist in the deployed venue config.
    #[arg(long, default_value_t = 1)]
    market_id: u16,

    /// Base (inventory) asset id — the market's base asset. Funded to the maker.
    #[arg(long, default_value_t = 1)]
    base_asset: u32,

    /// Quote (cash) asset id — the market's quote asset. Funded to the taker.
    #[arg(long, default_value_t = 100)]
    quote_asset: u32,

    /// Limit price as a decimal (scaled by 1e8). Within the market's price band.
    #[arg(long, default_value = "1000.00")]
    price: String,

    /// Order quantity as a decimal (scaled by 1e8). Within the market's size
    /// band; maker and taker use the same quantity so each fill is exact.
    #[arg(long, default_value = "1.0")]
    quantity: String,

    /// Use the server's venue TOML to seed and trade all markets. Requires a
    /// fresh benchmark cluster. Single-market price, quantity, and asset flags
    /// apply only to the default alternating workload.
    #[arg(long)]
    book_config: Option<PathBuf>,

    /// Number of price levels seeded per side in each market.
    #[arg(long, default_value_t = 64, requires = "book_config")]
    levels: u32,

    /// Number of resting orders seeded at each price level.
    #[arg(long, default_value_t = 16, requires = "book_config")]
    orders_per_level: u32,

    /// Account that supplies resting liquidity.
    #[arg(long, default_value_t = 1)]
    maker: u64,

    /// Account that takes resting liquidity.
    #[arg(long, default_value_t = 2)]
    taker: u64,

    /// Commands to measure (after seeding and warmup).
    #[arg(long, default_value_t = 1_000_000)]
    commands: u64,

    /// Commands to send before starting the measurement, so the pipeline
    /// and any election have settled.
    #[arg(long, default_value_t = 50_000)]
    warmup: u64,

    /// Maximum in-flight (sent but unacknowledged) commands. Raise to saturate
    /// a higher-latency cluster (ceiling ≈ in_flight / commit_latency), but if
    /// the summary reports `retransmitted prefixes > 0` the node's UDP ingress
    /// is dropping — lower this or raise the OS socket buffers (see the EC2
    /// guide's `net.core.rmem_max`).
    #[arg(long, default_value_t = 2048)]
    in_flight: u64,

    /// Resend the in-flight prefix if the commit watermark makes no progress
    /// for this long (milliseconds). Guards against a lost datagram.
    #[arg(long, default_value_t = 250)]
    stall_ms: u64,

    /// Socket send/receive buffer size in bytes. Raise for large in-flight so a
    /// burst of acks is not dropped by the kernel.
    #[arg(long, default_value_t = 16 * 1024 * 1024)]
    sockbuf: usize,

    /// Commands packed back to back into each datagram (capped by what fits
    /// in `MAX_PACKED_DATAGRAM_LEN`; 21 place commands do). 1 sends one
    /// command per datagram.
    #[arg(long, default_value_t = 21)]
    frames_per_datagram: usize,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let workload = if let Some(path) = &args.book_config {
        ensure!(
            args.maker != args.taker,
            "--maker and --taker must differ for deep books"
        );
        let config =
            VenueConfig::load(path).with_context(|| format!("loading {}", path.display()))?;
        Workload::Deep(Books::new(config, args.levels, args.orders_per_level)?)
    } else {
        Workload::Alternating {
            price: parse_scaled(&args.price).map_err(|error| anyhow!("--price: {error}"))?,
            quantity: parse_scaled(&args.quantity)
                .map_err(|error| anyhow!("--quantity: {error}"))?,
        }
    };
    let funding = workload.funding(&args);
    let first_seq = 1 + funding.len() as u64;
    ensure!(
        first_seq
            .checked_add(workload.seed_orders())
            .and_then(|seq| seq.checked_add(args.warmup))
            .and_then(|seq| seq.checked_add(args.commands))
            .is_some(),
        "command sequences overflow u64",
    );

    let socket = open_socket(args.sockbuf)?;
    let mut leader = args.target;
    let candidates: Vec<SocketAddr> = if args.peers.is_empty() {
        vec![args.target]
    } else {
        args.peers.clone()
    };

    eprintln!("discovering leader and funding accounts…");
    for (index, deposit) in funding.into_iter().enumerate() {
        await_funded(
            &socket,
            &mut leader,
            &candidates,
            args.venue_id,
            1 + index as u64,
            deposit,
        )?;
    }
    eprintln!("leader = {leader}; funded. driving load…");
    if let Workload::Deep(books) = &workload {
        books.describe();
    }

    let summary = run_load(
        &socket,
        &mut leader,
        &candidates,
        &args,
        &workload,
        first_seq,
    )?;
    summary.print();
    Ok(())
}

enum Workload {
    Alternating { price: u64, quantity: u64 },
    Deep(Books),
}

impl Workload {
    fn funding(&self, args: &Args) -> Vec<wire::Funding> {
        let deposit = |account_id, asset_id| wire::Funding {
            account_id,
            asset_id,
            amount: u128::MAX / 4,
        };
        match self {
            Self::Alternating { .. } => vec![
                deposit(args.maker, args.base_asset),
                deposit(args.taker, args.quote_asset),
            ],
            Self::Deep(books) => books
                .assets()
                .into_iter()
                .flat_map(|asset| [deposit(args.maker, asset), deposit(args.taker, asset)])
                .collect(),
        }
    }

    fn seed_orders(&self) -> u64 {
        match self {
            Self::Alternating { .. } => 0,
            Self::Deep(books) => books.seed_orders(),
        }
    }

    fn command(&self, args: &Args, first_seq: u64, sequence: u64) -> Command {
        let (price, quantity) = match *self {
            Self::Alternating { price, quantity } => (price, quantity),
            Self::Deep(ref books) => return books.command(args, first_seq, sequence),
        };
        let maker = (sequence - first_seq).is_multiple_of(2);
        let (account_id, side, disposition) = if maker {
            (args.maker, wire::Side::Sell, wire::Disposition::Resting)
        } else {
            (args.taker, wire::Side::Buy, wire::Disposition::Filled)
        };
        Command::Place(
            wire::PlaceOrder {
                order_sequence: sequence,
                account_id,
                market_id: args.market_id,
                side,
                order_type: wire::OrderType::Limit,
                time_in_force: wire::TimeInForce::GoodTilCancelled,
                post_only: false,
                self_trade_prevention: false,
                price,
                quantity,
            },
            disposition,
        )
    }
}

enum Command {
    Place(wire::PlaceOrder, wire::Disposition),
    Cancel(wire::CancelOrder),
}

impl Command {
    fn request(self) -> wire::Request {
        match self {
            Self::Place(order, _) => wire::Request::Place(order),
            Self::Cancel(order) => wire::Request::Cancel(order),
        }
    }

    fn matches(self, outcome: wire::Outcome) -> bool {
        match self {
            Self::Place(order, disposition) => {
                let (filled_quantity, resting_quantity) =
                    if disposition == wire::Disposition::Filled {
                        (order.quantity, 0)
                    } else {
                        (0, order.quantity)
                    };
                outcome
                    == (wire::Outcome::Placed {
                        order_sequence: order.order_sequence,
                        filled_quantity,
                        resting_quantity,
                        disposition,
                    })
            }
            Self::Cancel(order) => {
                matches!(outcome, wire::Outcome::Cancelled { order_sequence, .. } if order_sequence == order.order_sequence)
            }
        }
    }
}

struct Summary {
    measured: u64,
    measured_wal_range: (u64, u64),
    elapsed: Duration,
    in_flight: u64,
    retransmits: u64,
    not_leader: u64,
    latencies_us: Vec<u32>,
}

impl Summary {
    fn print(mut self) {
        let secs = self.elapsed.as_secs_f64().max(1e-9);
        let rate = self.measured as f64 / secs;
        self.latencies_us.sort_unstable();
        let pct = |p: f64| percentile(&self.latencies_us, p);
        println!("\n=== lightfin-loadgen ===");
        println!(
            "committed {} commands in {:.3}s = {:.0}/s",
            self.measured, secs, rate
        );
        if !self.latencies_us.is_empty() {
            let (first, last) = self.measured_wal_range;
            println!("measured WAL sequences: {first}..={last}");
            // With a deep window this is latency *at load* — each command queues
            // behind up to `in_flight` others, so it tracks in_flight / rate.
            // For the unloaded send→commit round trip, run with --in-flight 1.
            println!(
                "send→Committed latency at in-flight={}: p50={} p90={} p99={} p99.9={} max={} µs",
                self.in_flight,
                pct(50.0),
                pct(90.0),
                pct(99.0),
                pct(99.9),
                self.latencies_us.last().copied().unwrap_or(0),
            );
        }
        println!(
            "retransmitted prefixes: {}, NotLeader redirects: {}",
            self.retransmits, self.not_leader
        );
    }
}

fn run_load(
    socket: &UdpSocket,
    leader: &mut SocketAddr,
    candidates: &[SocketAddr],
    args: &Args,
    workload: &Workload,
    first_seq: u64,
) -> anyhow::Result<Summary> {
    let total = workload.seed_orders() + args.warmup + args.commands;
    let last_seq = first_seq + total - 1;
    let measure_from = last_seq + 1 - args.commands;

    let window = args.in_flight.max(1);
    let ring = (window * 2).next_power_of_two() as usize;
    let mask = ring - 1;
    let mut sent_at: Vec<Option<Instant>> = vec![None; ring];
    let mut acked: Vec<bool> = vec![false; ring];

    // `base` is the next sequence we need an ack for. `sent_upto` can rewind
    // on retry, while `highest_sent` lets us accept late acks for prior sends.
    let mut base = first_seq;
    let mut sent_upto = first_seq - 1;
    let mut highest_sent = sent_upto;

    let mut latencies: Vec<u32> = Vec::with_capacity(args.commands.min(5_000_000) as usize);
    let mut measured: u64 = 0;
    let mut measured_wal_range = (0, 0);
    let mut measure_start = None;

    let mut retransmits = 0u64;
    let mut not_leader = 0u64;
    let mut cand_idx = 0usize;
    let mut last_progress = Instant::now();
    let mut last_retry = last_progress;
    let mut last_report = Instant::now();

    let per_datagram = args.frames_per_datagram.max(1);
    let mut encoded = vec![[0u8; wire::MAX_PACKED_DATAGRAM_LEN]; udp::BATCH];
    let mut encoded_len = [0usize; udp::BATCH];
    let mut encoded_frames = [0u64; udp::BATCH];
    let mut sender = udp::SendBatch::new();
    let mut receiver = udp::RecvBatch::new(wire::MAX_PACKED_DATAGRAM_LEN);
    let stall = Duration::from_millis(args.stall_ms);

    while base <= last_seq {
        // 1. Drain all available responses.
        loop {
            let received = receiver.recv(socket, udp::BATCH).context("recv")?;
            if received == 0 {
                break;
            }
            for index in 0..received {
                for frame in wire::frames(receiver.get(index).0) {
                    let Ok(frame) = frame else {
                        break;
                    };
                    let Ok(frame) = wire::decode_response(frame) else {
                        continue;
                    };
                    match frame.message {
                        wire::Response::Committed {
                            wal_sequence,
                            outcome,
                        } => {
                            let seq = frame.sequence;
                            let slot = (seq as usize) & mask;
                            if seq < base || seq > highest_sent || acked[slot] {
                                continue;
                            }
                            let received_at = Instant::now();
                            ensure!(
                                workload.command(args, first_seq, seq).matches(outcome),
                                "unexpected committed outcome for sequence {seq}: {outcome:?}",
                            );
                            acked[slot] = true;
                            if seq >= measure_from {
                                let us = (received_at - sent_at[slot].expect("command was sent"))
                                    .as_micros();
                                latencies.push(us.min(u32::MAX as u128) as u32);
                                if seq == measure_from {
                                    measured_wal_range.0 = wal_sequence;
                                }
                                if seq == last_seq {
                                    measured_wal_range.1 = wal_sequence;
                                }
                            }
                            // Advance the contiguous commit frontier.
                            while base <= highest_sent && acked[(base as usize) & mask] {
                                let slot = (base as usize) & mask;
                                acked[slot] = false;
                                sent_at[slot] = None;
                                if base >= measure_from {
                                    measured += 1;
                                }
                                base += 1;
                                last_progress = received_at;
                            }
                            sent_upto = sent_upto.max(base - 1);
                        }
                        wire::Response::NotApplied { expected_sequence } => {
                            // The node has a gap; rewind the send pointer so we
                            // resend from what it expects. Already-committed
                            // resends replay their recorded outcome (dedupe).
                            if expected_sequence >= base && expected_sequence <= sent_upto + 1 {
                                sent_upto = expected_sequence - 1;
                            }
                        }
                        wire::Response::NotLeader { leader: to, .. } => {
                            not_leader += 1;
                            match to {
                                Some(addr) => *leader = addr,
                                None => {
                                    if !candidates.is_empty() {
                                        cand_idx = (cand_idx + 1) % candidates.len();
                                        *leader = candidates[cand_idx];
                                    }
                                }
                            }
                            // Resend the whole in-flight window to the new leader.
                            sent_upto = base - 1;
                        }
                        wire::Response::ProtocolError(code) => {
                            // EngineUnavailable is transient (leader not ready
                            // yet / fsync stall); anything else is a bug.
                            if !matches!(code, wire::ProtocolErrorCode::EngineUnavailable) {
                                bail!("protocol error {code:?} for sequence {}", frame.sequence);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }

        // 2. If the commit frontier has stalled, resend the in-flight prefix.
        ensure!(
            base > last_seq || last_progress.elapsed() < Duration::from_secs(30),
            "no commit progress for 30s starting at sequence {base}",
        );
        if base <= last_seq && last_progress.max(last_retry).elapsed() > stall {
            sent_upto = base - 1;
            retransmits += 1;
            last_retry = Instant::now();
        }

        // 3. Fill the window: commands packed into datagrams, a batch of
        // datagrams per syscall. In-flight = sent_upto + 1 - base (base <=
        // sent_upto + 1 always), computed without underflow.
        while sent_upto < last_seq && (sent_upto + 1 - base) < window {
            let room = (window - (sent_upto + 1 - base))
                .min(last_seq - sent_upto)
                .min((udp::BATCH * per_datagram) as u64);
            let last = sent_upto + room;
            let mut seq = sent_upto + 1;
            let mut count = 0;
            while seq <= last && count < udp::BATCH {
                let (mut len, mut frames) = (0, 0);
                while seq <= last && frames < per_datagram as u64 {
                    let frame = wire::Frame {
                        venue_id: args.venue_id,
                        sequence: seq,
                        message: workload.command(args, first_seq, seq).request(),
                    };
                    match wire::encode_request(&frame, &mut encoded[count][len..]) {
                        Ok(frame_len) => len += frame_len,
                        Err(wire::CodecError::BufferTooSmall) if frames > 0 => break,
                        Err(e) => bail!("encoding command {seq}: {e:?}"),
                    }
                    frames += 1;
                    seq += 1;
                }
                encoded_len[count] = len;
                encoded_frames[count] = frames;
                count += 1;
            }
            let mut datagrams = [(&[][..], udp::UNSPECIFIED); udp::BATCH];
            for slot in 0..count {
                datagrams[slot] = (&encoded[slot][..encoded_len[slot]], *leader);
            }
            let now = Instant::now();
            let sent = match sender.send(socket, &datagrams[..count]) {
                Ok(sent) => sent,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e).context("send"),
            };
            let commands: u64 = encoded_frames[..sent].iter().sum();
            for seq in sent_upto + 1..=sent_upto + commands {
                sent_at[(seq as usize) & mask].get_or_insert(now);
            }
            sent_upto += commands;
            highest_sent = highest_sent.max(sent_upto);
            if sent_upto >= measure_from {
                measure_start.get_or_insert(now);
            }
            if sent < count {
                break; // The socket buffer is full; drain acks first.
            }
        }

        // 4. Periodic progress line.
        if last_report.elapsed() >= Duration::from_secs(1) {
            let done = base - first_seq;
            eprintln!(
                "  committed {done}/{total} (in-flight {})",
                sent_upto + 1 - base
            );
            last_report = Instant::now();
        }
    }

    let elapsed = measure_start.map_or(Duration::ZERO, |started| last_progress - started);
    Ok(Summary {
        measured,
        measured_wal_range,
        elapsed,
        in_flight: window,
        retransmits,
        not_leader,
        latencies_us: latencies,
    })
}

/// Sends a deposit as `(venue, sequence)` and blocks until it commits, handling
/// `NotLeader` (switch leader / rotate candidates) and transient
/// `EngineUnavailable`. Used for funding and leader discovery.
fn await_funded(
    socket: &UdpSocket,
    leader: &mut SocketAddr,
    candidates: &[SocketAddr],
    venue_id: u32,
    sequence: u64,
    funding: wire::Funding,
) -> anyhow::Result<()> {
    let mut send_buf = [0u8; wire::MAX_COMMAND_DATAGRAM_LEN];
    let mut recv_buf = [0u8; wire::MAX_PACKED_DATAGRAM_LEN];
    let mut cand_idx = 0usize;
    let overall_deadline = Instant::now() + Duration::from_secs(30);

    loop {
        let frame = wire::Frame {
            venue_id,
            sequence,
            message: wire::Request::Deposit(funding),
        };
        let len = wire::encode_request(&frame, &mut send_buf)
            .map_err(|e| anyhow!("encoding command: {e:?}"))?;
        socket
            .send_to(&send_buf[..len], *leader)
            .context("send_to")?;

        let resend_at = Instant::now() + Duration::from_millis(500);
        'wait: loop {
            if Instant::now() > resend_at {
                break; // resend
            }
            match socket.recv_from(&mut recv_buf) {
                Ok((n, _)) => {
                    for frame in wire::frames(&recv_buf[..n]) {
                        let Ok(frame) = frame else {
                            break;
                        };
                        let Ok(response) = wire::decode_response(frame) else {
                            continue;
                        };
                        if response.sequence != sequence {
                            continue;
                        }
                        match response.message {
                            wire::Response::Committed {
                                outcome: wire::Outcome::Funded { .. },
                                ..
                            } => return Ok(()),
                            wire::Response::Committed { outcome, .. } => {
                                bail!(
                                    "unexpected funding outcome for sequence {sequence}: {outcome:?}"
                                );
                            }
                            // expected past us ⇒ already applied on an earlier try.
                            wire::Response::NotApplied { expected_sequence }
                                if expected_sequence > sequence =>
                            {
                                return Ok(());
                            }
                            wire::Response::NotApplied { .. } => break 'wait,
                            wire::Response::NotLeader { leader: to, .. } => {
                                match to {
                                    Some(addr) => *leader = addr,
                                    None if !candidates.is_empty() => {
                                        cand_idx = (cand_idx + 1) % candidates.len();
                                        *leader = candidates[cand_idx];
                                    }
                                    None => {}
                                }
                                break 'wait;
                            }
                            wire::Response::ProtocolError(
                                wire::ProtocolErrorCode::EngineUnavailable,
                            ) => break 'wait,
                            wire::Response::ProtocolError(code) => {
                                bail!("protocol error {code:?} while funding sequence {sequence}")
                            }
                            _ => {}
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_micros(200));
                }
                Err(e) => return Err(e).context("recv_from"),
            }
        }
        if Instant::now() > overall_deadline {
            bail!(
                "no Committed ack for sequence {sequence} within 30s — is a leader up and reachable at {leader}?"
            );
        }
    }
}

fn open_socket(bufsize: usize) -> anyhow::Result<UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    let _ = socket.set_recv_buffer_size(bufsize);
    let _ = socket.set_send_buffer_size(bufsize);
    socket.bind(&"0.0.0.0:0".parse::<SocketAddr>().unwrap().into())?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

fn percentile(sorted_us: &[u32], p: f64) -> u32 {
    if sorted_us.is_empty() {
        return 0;
    }
    let rank = ((p / 100.0) * (sorted_us.len() - 1) as f64).round() as usize;
    sorted_us[rank.min(sorted_us.len() - 1)]
}
