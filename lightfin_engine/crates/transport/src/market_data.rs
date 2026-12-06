use std::io;
use std::net::{SocketAddr, UdpSocket};

use engine::matching::OrderSide;
use engine::record::AmendedRecord;
use engine::{Market, MarketChange, Record};
use lightfin_protocol::{self as wire, EventFrame, MarketEvent};
use thiserror::Error;

use crate::feed_batch::FeedBatch;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MarketDataCounters {
    pub records_seen: u64,
    pub events_attempted: u64,
    pub events_sent: u64,
    pub events_dropped: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PublishResult {
    pub events: usize,
    pub sent: usize,
}

#[derive(Debug, Error)]
pub enum PublishError {
    #[error("a single durable record produced more than u32::MAX public events")]
    TooManyEvents,
    #[error("market-data packet sequence exhausted")]
    SequenceExhausted,
    #[error("invalid market definition in durable record: {0}")]
    MarketDefinition(#[from] wire::CodecError),
}

/// Best-effort sequenced UDP publisher. `destination` may be a multicast or
/// unicast address; multicast interface and TTL are configured on `socket`
/// by the embedding process.
pub struct MarketDataPublisher {
    socket: UdpSocket,
    destination: SocketAddr,
    stream_epoch: u64,
    next_packet_sequence: u64,
    batch: FeedBatch<{ wire::MAX_DATAGRAM_LEN }>,
    counters: MarketDataCounters,
}

impl MarketDataPublisher {
    pub fn new(socket: UdpSocket, destination: SocketAddr, stream_epoch: u64) -> io::Result<Self> {
        if stream_epoch == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "market-data stream epoch must be non-zero",
            ));
        }
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            destination,
            stream_epoch,
            next_packet_sequence: 1,
            batch: FeedBatch::new(),
            counters: MarketDataCounters::default(),
        })
    }

    pub fn stream_epoch(&self) -> u64 {
        self.stream_epoch
    }

    /// Retunes the stream to a new epoch, restarting its packet sequence. A
    /// zero epoch is ignored (the epoch must stay non-zero). Under replication
    /// the epoch is the raft term, so a new leader means a new epoch and every
    /// consumer recovers from its cursor. A no-op when the epoch is unchanged.
    pub fn set_stream_epoch(&mut self, stream_epoch: u64) {
        if stream_epoch == 0 || stream_epoch == self.stream_epoch {
            return;
        }
        self.stream_epoch = stream_epoch;
        self.next_packet_sequence = 1;
    }

    pub fn next_packet_sequence(&self) -> u64 {
        self.next_packet_sequence
    }

    pub fn counters(&self) -> MarketDataCounters {
        self.counters
    }

    /// Publishes every public event derived from one durable record.
    /// Funding, rejections, and the venue binding produce no public output.
    /// The same method can drive live multicast or a unicast replay stream.
    pub fn publish_record(
        &mut self,
        wal_sequence: u64,
        record: &Record,
    ) -> Result<PublishResult, PublishError> {
        let sent_before = self.counters.events_sent;
        let attempted_before = self.counters.events_attempted;
        let result = self.queue_record(wal_sequence, record);
        self.flush();
        result?;
        Ok(PublishResult {
            events: (self.counters.events_attempted - attempted_before) as usize,
            sent: (self.counters.events_sent - sent_before) as usize,
        })
    }

    pub(crate) fn queue_record(
        &mut self,
        wal_sequence: u64,
        record: &Record,
    ) -> Result<(), PublishError> {
        self.counters.records_seen += 1;
        let mut publish_error = None;
        visit_public_events(record, |event_index, event| {
            if publish_error.is_none()
                && let Err(error) = self.publish(wal_sequence, event_index, event)
            {
                publish_error = Some(error);
            }
        })?;
        publish_error.map_or(Ok(()), Err)
    }

    pub(crate) fn flush(&mut self) {
        let (sent, dropped) = self.batch.flush(&self.socket, self.destination);
        self.counters.events_sent += sent;
        self.counters.events_dropped += dropped;
    }

    fn publish(
        &mut self,
        wal_sequence: u64,
        event_index: u32,
        event: MarketEvent,
    ) -> Result<(), PublishError> {
        let packet_sequence = self.next_packet_sequence;
        self.next_packet_sequence = self
            .next_packet_sequence
            .checked_add(1)
            .ok_or(PublishError::SequenceExhausted)?;
        self.counters.events_attempted += 1;
        let frame = EventFrame {
            stream_epoch: self.stream_epoch,
            packet_sequence,
            wal_sequence,
            event_index,
            event,
        };
        if self.batch.queue(|buffer| {
            wire::encode_event(&frame, buffer).expect("typed feed event fits protocol maximum")
        }) {
            self.flush();
        }
        Ok(())
    }
}

/// Visits public events in their canonical order without allocating. Live
/// multicast and WAL recovery both call this function, so they cannot drift
/// into different interpretations of a durable record.
pub fn visit_public_events(
    record: &Record,
    mut visitor: impl FnMut(u32, MarketEvent),
) -> Result<usize, PublishError> {
    let mut count = 0;
    match record {
        Record::Placed(placed)
        | Record::Amended(AmendedRecord {
            replacement: placed,
            ..
        }) => {
            for (index, fill) in placed.fills.iter().enumerate() {
                let event_index = u32::try_from(index).map_err(|_| PublishError::TooManyEvents)?;
                visitor(
                    event_index,
                    MarketEvent::Trade {
                        market_id: placed.market_id.0,
                        aggressor_side: side(placed.side),
                        maker_venue_id: fill.maker_order_id.venue.0,
                        maker_order_sequence: fill.maker_order_id.sequence,
                        taker_venue_id: placed.order_id.venue.0,
                        taker_order_sequence: placed.order_id.sequence,
                        price: fill.price,
                        quantity: fill.quantity,
                        maker_remaining_quantity: fill.maker_remaining_quantity,
                        executed_at_millis: placed.executed_at_millis,
                    },
                );
                count += 1;
            }
            let order_event = match record {
                Record::Amended(amended) => Some(MarketEvent::OrderAmended {
                    market_id: placed.market_id.0,
                    side: side(placed.side),
                    order_venue_id: placed.order_id.venue.0,
                    order_sequence: placed.order_id.sequence,
                    price: placed.price,
                    previous_quantity: amended.previous_quantity,
                    resting_quantity: placed.resting_quantity,
                    priority_retained: amended.priority_retained,
                }),
                _ if placed.resting_quantity != 0 => Some(MarketEvent::OrderRested {
                    market_id: placed.market_id.0,
                    side: side(placed.side),
                    order_venue_id: placed.order_id.venue.0,
                    order_sequence: placed.order_id.sequence,
                    price: placed.price,
                    quantity: placed.resting_quantity,
                }),
                _ => None,
            };
            if let Some(event) = order_event {
                let event_index = u32::try_from(count).map_err(|_| PublishError::TooManyEvents)?;
                visitor(event_index, event);
                count += 1;
            }
        }
        Record::Cancelled(cancelled) => {
            visitor(
                0,
                MarketEvent::OrderCancelled {
                    market_id: cancelled.market_id.0,
                    order_venue_id: cancelled.order_id.venue.0,
                    order_sequence: cancelled.order_id.sequence,
                    cancelled_quantity: cancelled.cancelled_quantity,
                },
            );
            count = 1;
        }
        Record::MarketChanged { change, .. } => {
            let event = match change {
                MarketChange::List(market) => MarketEvent::MarketListed(market_definition(market)?),
                MarketChange::SetStatus { market_id, status } => MarketEvent::MarketStatusChanged {
                    market_id: market_id.0,
                    status: super::wire_market_status(*status),
                },
            };
            visitor(0, event);
            count = 1;
        }
        Record::Binding { .. } | Record::Rejected { .. } => {}
    }
    Ok(count)
}

fn market_definition(market: &Market) -> Result<wire::MarketDefinition, wire::CodecError> {
    fn padded<const N: usize>(name: &str) -> Result<[u8; N], wire::CodecError> {
        let mut bytes = [0; N];
        bytes
            .get_mut(..name.len())
            .ok_or(wire::CodecError::InvalidField)?
            .copy_from_slice(name.as_bytes());
        Ok(bytes)
    }
    Ok(wire::MarketDefinition {
        market_id: market.id.0,
        symbol: padded(&market.symbol)?,
        tick_size: market.tick_size,
        lot_size: market.lot_size,
        min_order_size: market.min_order_size,
        max_order_quantity: market.max_order_quantity,
        min_price: market.min_price,
        max_price: market.max_price,
        max_orders: market.max_orders,
        max_price_levels: market.max_price_levels,
    })
}

fn side(side: OrderSide) -> wire::Side {
    match side {
        OrderSide::Buy => wire::Side::Buy,
        OrderSide::Sell => wire::Side::Sell,
    }
}
