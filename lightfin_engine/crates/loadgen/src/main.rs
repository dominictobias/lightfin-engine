//! `lightfin-loadgen` — a UDP command-plane load generator.
//!
//! It speaks the trusted-gateway wire protocol (`lightfin-protocol`) directly:
//! it funds two accounts, then drives an alternating maker/taker limit-order
//! workload (each taker exactly fills the resting maker, so the book stays
//! tiny and every command exercises match + settle) against a node's command
//! plane, following `NotLeader` redirects. It measures **committed**
//! throughput and send->commit latency — i.e. the quorum round trip that is the
//! binding constraint once the matching path is off the critical path.
//!
//! Run it **on the leader host** against `127.0.0.1:<bind>`: the command
//! ingress is then loopback, but the replication it triggers still crosses the
//! real LAN to the two followers, so the committed-throughput number reflects
//! real inter-host consensus. See `docs/ec2-cluster.md`.
//!
//! The defaults match market 1 (BTC-USD) of `config/venue.example.toml`. If you
//! deploy a different venue config, pass `--market-id/--base-asset/--quote-asset`
//! and a `--price`/`--quantity` within that market's limits.

use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use clap::Parser;
use lightfin_protocol as wire;
use lightfin_transport::udp;

/// The engine's fixed-point scale (1e8). Decimal `--price`/`--quantity` are
/// converted to this, matching the venue config's conversion.
const SCALE: u64 = 100_000_000;

#[derive(Debug, Parser)]
#[command(name = "lightfin-loadgen", about)]
struct Args {
    /// Node command-plane address to start against. `NotLeader` redirects are
    /// followed, so any node works; prefer the leader (or localhost on it).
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

    /// Maker (selling) account id.
    #[arg(long, default_value_t = 1)]
    maker: u64,

    /// Taker (buying) account id.
    #[arg(long, default_value_t = 2)]
    taker: u64,

    /// Place commands to measure (after warmup).
    #[arg(long, default_value_t = 1_000_000)]
    commands: u64,

    /// Place commands to send before starting the measurement, so the pipeline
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
    let price = to_fixed(&args.price).context("parsing --price")?;
    let quantity = to_fixed(&args.quantity).context("parsing --quantity")?;

    let socket = open_socket(args.sockbuf)?;
    let mut leader = args.target;
    let candidates: Vec<SocketAddr> = if args.peers.is_empty() {
        vec![args.target]
    } else {
        args.peers.clone()
    };

    // Fund both accounts (sequences 1 and 2). Huge deposits so nothing in the
    // run can run out of inventory or cash.
    let endowment = u128::MAX / 4;
    eprintln!("discovering leader and funding accounts…");
    await_committed(&socket, &mut leader, &candidates, args.venue_id, 1, || {
        wire::Request::Deposit(wire::Funding {
            account_id: args.maker,
            asset_id: args.base_asset,
            amount: endowment,
        })
    })?;
    await_committed(&socket, &mut leader, &candidates, args.venue_id, 2, || {
        wire::Request::Deposit(wire::Funding {
            account_id: args.taker,
            asset_id: args.quote_asset,
            amount: endowment,
        })
    })?;
    eprintln!("leader = {leader}; funded. driving load…");

    let summary = run_load(&socket, &mut leader, &candidates, &args, price, quantity)?;
    summary.print();
    Ok(())
}

/// Builds the place command for place-index `i` (0-based): even is the maker's
/// resting sell, odd is the taker's crossing buy. `sequence` is both the
/// command sequence and the order sequence (so order ids are unique).
fn place_request(args: &Args, price: u64, quantity: u64, i: u64, sequence: u64) -> wire::Request {
    let maker = i.is_multiple_of(2);
    wire::Request::Place(wire::PlaceOrder {
        order_sequence: sequence,
        account_id: if maker { args.maker } else { args.taker },
        market_id: args.market_id,
        side: if maker {
            wire::Side::Sell
        } else {
            wire::Side::Buy
        },
        order_type: wire::OrderType::Limit,
        time_in_force: wire::TimeInForce::GoodTilCancelled,
        post_only: false,
        self_trade_prevention: false,
        price,
        quantity,
    })
}

struct Summary {
    measured: u64,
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
    price: u64,
    quantity: u64,
) -> anyhow::Result<Summary> {
    const FIRST_PLACE_SEQ: u64 = 3; // sequences 1,2 are the funding deposits.
    let total = args.warmup + args.commands;
    let last_seq = FIRST_PLACE_SEQ + total - 1;
    let measure_from = FIRST_PLACE_SEQ + args.warmup;

    let window = args.in_flight.max(1);
    let ring = (window * 2).next_power_of_two() as usize;
    let mask = ring - 1;
    let mut sent_at: Vec<Instant> = vec![Instant::now(); ring];
    let mut acked: Vec<bool> = vec![false; ring];

    // `base` is the next sequence we still need an ack for; everything below it
    // is committed. `sent_upto` is the highest sequence put on the wire.
    let mut base = FIRST_PLACE_SEQ;
    let mut sent_upto = FIRST_PLACE_SEQ - 1;

    let mut latencies: Vec<u32> = Vec::with_capacity(args.commands.min(5_000_000) as usize);
    let mut measured: u64 = 0;
    let mut measuring = false;
    let mut measure_start = Instant::now();

    let mut retransmits = 0u64;
    let mut not_leader = 0u64;
    let mut cand_idx = 0usize;
    let mut last_progress = Instant::now();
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
                        wire::Response::Committed { .. } => {
                            let seq = frame.sequence;
                            if seq >= base && seq <= sent_upto && !acked[(seq as usize) & mask] {
                                acked[(seq as usize) & mask] = true;
                                if seq >= measure_from {
                                    if !measuring {
                                        measuring = true;
                                        measure_start = Instant::now();
                                    }
                                    let us = sent_at[(seq as usize) & mask].elapsed().as_micros();
                                    latencies.push(us.min(u32::MAX as u128) as u32);
                                }
                            }
                            // Advance the contiguous commit frontier.
                            while base <= sent_upto && acked[(base as usize) & mask] {
                                acked[(base as usize) & mask] = false;
                                if base >= measure_from {
                                    measured += 1;
                                }
                                base += 1;
                                last_progress = Instant::now();
                            }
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
        if base <= last_seq && last_progress.elapsed() > stall {
            sent_upto = base - 1;
            retransmits += 1;
            last_progress = Instant::now();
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
                        message: place_request(args, price, quantity, seq - FIRST_PLACE_SEQ, seq),
                    };
                    match wire::encode_request(&frame, &mut encoded[count][len..]) {
                        Ok(frame_len) => len += frame_len,
                        Err(wire::CodecError::BufferTooSmall) if frames > 0 => break,
                        Err(e) => bail!("encoding place command: {e:?}"),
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
            let sent = match sender.send(socket, &datagrams[..count]) {
                Ok(sent) => sent,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e).context("send"),
            };
            let commands: u64 = encoded_frames[..sent].iter().sum();
            let now = Instant::now();
            for seq in sent_upto + 1..=sent_upto + commands {
                sent_at[(seq as usize) & mask] = now;
                acked[(seq as usize) & mask] = false;
            }
            sent_upto += commands;
            if sent < count {
                break; // The socket buffer is full; drain acks first.
            }
        }

        // 4. Periodic progress line.
        if last_report.elapsed() >= Duration::from_secs(1) {
            let done = base.saturating_sub(FIRST_PLACE_SEQ);
            eprintln!(
                "  committed {done}/{total} (in-flight {})",
                sent_upto + 1 - base
            );
            last_report = Instant::now();
        }
    }

    let elapsed = if measuring {
        measure_start.elapsed()
    } else {
        Duration::from_secs(0)
    };
    Ok(Summary {
        measured,
        elapsed,
        in_flight: window,
        retransmits,
        not_leader,
        latencies_us: latencies,
    })
}

/// Sends `build()` as `(venue, sequence)` and blocks until it commits, handling
/// `NotLeader` (switch leader / rotate candidates) and transient
/// `EngineUnavailable`. Used for funding and leader discovery.
fn await_committed(
    socket: &UdpSocket,
    leader: &mut SocketAddr,
    candidates: &[SocketAddr],
    venue_id: u32,
    sequence: u64,
    build: impl Fn() -> wire::Request,
) -> anyhow::Result<()> {
    let mut send_buf = [0u8; wire::MAX_COMMAND_DATAGRAM_LEN];
    let mut recv_buf = [0u8; wire::MAX_PACKED_DATAGRAM_LEN];
    let mut cand_idx = 0usize;
    let overall_deadline = Instant::now() + Duration::from_secs(30);

    loop {
        let frame = wire::Frame {
            venue_id,
            sequence,
            message: build(),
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
                            wire::Response::Committed { .. } => return Ok(()),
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

/// Parses a decimal string into engine 1e8 fixed point (e.g. "1000.00" ->
/// 100_000_000_000). Rejects more than 8 fractional digits.
fn to_fixed(input: &str) -> anyhow::Result<u64> {
    let (int_part, frac_part) = match input.split_once('.') {
        Some((i, f)) => (i, f),
        None => (input, ""),
    };
    if frac_part.len() > 8 {
        bail!("{input}: more than 8 fractional digits");
    }
    let int: u64 = int_part
        .parse()
        .with_context(|| format!("integer part of {input}"))?;
    let frac: u64 = if frac_part.is_empty() {
        0
    } else {
        let padded = format!("{frac_part:0<8}");
        padded
            .parse()
            .with_context(|| format!("fractional part of {input}"))?
    };
    int.checked_mul(SCALE)
        .and_then(|scaled| scaled.checked_add(frac))
        .ok_or_else(|| anyhow!("{input}: value too large for the engine's u64 fixed point"))
}

fn percentile(sorted_us: &[u32], p: f64) -> u32 {
    if sorted_us.is_empty() {
        return 0;
    }
    let rank = ((p / 100.0) * (sorted_us.len() - 1) as f64).round() as usize;
    sorted_us[rank.min(sorted_us.len() - 1)]
}
