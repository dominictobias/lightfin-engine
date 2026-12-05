//! Durable private account effects for venue-owned projections.
//!
//! Every event is derived only from its source WAL record. Live publication
//! and cold replay therefore share one interpretation, and a consumer can
//! apply `(wal_sequence, event_index)` idempotently without reproducing the
//! engine's accounting rules.

use std::io;
use std::net::{SocketAddr, UdpSocket};

use engine::Amount;
use engine::matching::OrderSide;
use engine::record::{PlacedRecord, Record, SpotPlacement};
use engine::state::quote_amount;
use lightfin_protocol::{
    self as wire, AccountEvent, FundingDirection, LiquidityRole, PrivateEventFrame,
};
use thiserror::Error;

use crate::feed_batch::FeedBatch;
use crate::{wire_disposition, wire_rejection};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrivateDataCounters {
    pub records_seen: u64,
    pub events_attempted: u64,
    pub events_sent: u64,
    pub events_dropped: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrivatePublishResult {
    pub events: usize,
    pub sent: usize,
}

#[derive(Debug, Error)]
pub enum PrivatePublishError {
    #[error("a single durable record produced more than u32::MAX private events")]
    TooManyEvents,
    #[error("private-data packet sequence exhausted")]
    SequenceExhausted,
}

/// Best-effort live private feed. Consumers detect packet gaps and use
/// [`crate::replay_private_events`] to repair them, falling back to an account
/// snapshot when the requested WAL range has been compacted. The destination
/// must be trusted: frames contain account ids and balance movements.
pub struct PrivateDataPublisher {
    socket: UdpSocket,
    destination: SocketAddr,
    stream_epoch: u64,
    next_packet_sequence: u64,
    batch: FeedBatch<{ wire::MAX_DATAGRAM_LEN }>,
    counters: PrivateDataCounters,
}

impl PrivateDataPublisher {
    pub fn new(socket: UdpSocket, destination: SocketAddr, stream_epoch: u64) -> io::Result<Self> {
        if stream_epoch == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "private-data stream epoch must be non-zero",
            ));
        }
        socket.set_nonblocking(true)?;
        Ok(Self {
            socket,
            destination,
            stream_epoch,
            next_packet_sequence: 1,
            batch: FeedBatch::new(),
            counters: PrivateDataCounters::default(),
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

    pub fn counters(&self) -> PrivateDataCounters {
        self.counters
    }

    pub fn publish_record(
        &mut self,
        wal_sequence: u64,
        record: &Record,
    ) -> Result<PrivatePublishResult, PrivatePublishError> {
        let sent_before = self.counters.events_sent;
        let attempted_before = self.counters.events_attempted;
        let result = self.queue_record(wal_sequence, record);
        self.flush();
        result?;
        Ok(PrivatePublishResult {
            events: (self.counters.events_attempted - attempted_before) as usize,
            sent: (self.counters.events_sent - sent_before) as usize,
        })
    }

    pub(crate) fn queue_record(
        &mut self,
        wal_sequence: u64,
        record: &Record,
    ) -> Result<(), PrivatePublishError> {
        self.counters.records_seen += 1;
        let mut publish_error = None;
        visit_private_events(record, |event_index, event_count, event| {
            if publish_error.is_none()
                && let Err(error) = self.publish(wal_sequence, event_index, event_count, event)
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
        event_count: u32,
        event: AccountEvent,
    ) -> Result<(), PrivatePublishError> {
        let packet_sequence = self.next_packet_sequence;
        self.next_packet_sequence = self
            .next_packet_sequence
            .checked_add(1)
            .ok_or(PrivatePublishError::SequenceExhausted)?;
        self.counters.events_attempted += 1;
        let frame = PrivateEventFrame {
            stream_epoch: self.stream_epoch,
            packet_sequence,
            wal_sequence,
            event_index,
            event_count,
            event,
        };
        if self.batch.queue(|buffer| {
            wire::encode_private_event(&frame, buffer)
                .expect("typed feed event fits protocol maximum")
        }) {
            self.flush();
        }
        Ok(())
    }
}

/// Visits the private effects of one record in canonical order.
///
/// Spot placements emit the reservation, maker/taker fill pairs, and any
/// collateral release. Venue-cleared placements emit executions in fill
/// order followed by the placement outcome. Apply the full `event_count`
/// atomically.
pub fn visit_private_events(
    record: &Record,
    mut visitor: impl FnMut(u32, u32, AccountEvent),
) -> Result<usize, PrivatePublishError> {
    let count = private_event_count(record)?;
    let mut index = 0_u32;
    let mut emit = |event| {
        visitor(index, count, event);
        index += 1;
    };
    match record {
        Record::Placed(placed) => {
            if let Some(spot) = placed.settlement {
                visit_spot_placement(placed, spot, &mut emit);
            } else {
                let mut filled_quantity = 0;
                for (fill_index, fill) in placed.fills.iter().enumerate() {
                    filled_quantity += fill.quantity;
                    emit(AccountEvent::VenueExecution {
                        fill_index: fill_index as u32,
                        market_id: placed.market_id.0,
                        maker_venue_id: fill.maker_order_id.venue.0,
                        maker_order_sequence: fill.maker_order_id.sequence,
                        maker_account_id: fill.maker_account.0,
                        taker_venue_id: placed.order_id.venue.0,
                        taker_order_sequence: placed.order_id.sequence,
                        taker_account_id: placed.account.0,
                        aggressor_side: wire_side(placed.side),
                        price: fill.price,
                        quantity: fill.quantity,
                        maker_remaining_quantity: fill.maker_remaining_quantity,
                        executed_at_millis: placed.executed_at_millis,
                    });
                }
                emit(AccountEvent::VenueOrderPlaced {
                    venue_id: placed.cmd_id.venue.0,
                    command_sequence: placed.cmd_id.sequence,
                    order_venue_id: placed.order_id.venue.0,
                    order_sequence: placed.order_id.sequence,
                    account_id: placed.account.0,
                    market_id: placed.market_id.0,
                    side: wire_side(placed.side),
                    price: placed.price,
                    filled_quantity,
                    resting_quantity: placed.resting_quantity,
                    disposition: wire_disposition(placed.disposition),
                });
            }
        }
        Record::Cancelled(cancelled) => {
            emit(if let Some(spot) = cancelled.settlement {
                AccountEvent::Released {
                    account_id: cancelled.account.0,
                    order_venue_id: cancelled.order_id.venue.0,
                    order_sequence: cancelled.order_id.sequence,
                    reservation_id: spot.reservation_id.0,
                    asset_id: spot.reserved_asset.0,
                    amount: spot.released_amount,
                }
            } else {
                AccountEvent::VenueOrderCancelled {
                    venue_id: cancelled.cmd_id.venue.0,
                    command_sequence: cancelled.cmd_id.sequence,
                    order_venue_id: cancelled.order_id.venue.0,
                    order_sequence: cancelled.order_id.sequence,
                    account_id: cancelled.account.0,
                    market_id: cancelled.market_id.0,
                    cancelled_quantity: cancelled.cancelled_quantity,
                }
            });
        }
        Record::Deposited(funding) | Record::Withdrawn(funding) => {
            emit(AccountEvent::Funding {
                account_id: funding.account.0,
                asset_id: funding.asset.0,
                direction: if matches!(record, Record::Deposited(_)) {
                    FundingDirection::Deposit
                } else {
                    FundingDirection::Withdrawal
                },
                amount: funding.amount,
            });
        }
        Record::Rejected { cmd_id, rejection } => {
            let (reason, detail) = wire_rejection(*rejection);
            emit(AccountEvent::CommandRejected {
                venue_id: cmd_id.venue.0,
                command_sequence: cmd_id.sequence,
                reason,
                detail,
            });
        }
        Record::Binding { .. } | Record::MarketChanged { .. } => {}
    }
    debug_assert_eq!(index, count);
    Ok(index as usize)
}

fn private_event_count(record: &Record) -> Result<u32, PrivatePublishError> {
    let count = match record {
        Record::Placed(placed) => {
            let fills = placed.fills.len();
            let count = match placed.settlement {
                Some(spot) => fills.checked_mul(2).and_then(|fills| {
                    fills.checked_add(1 + usize::from(spot.taker_release.is_some()))
                }),
                None => fills.checked_add(1),
            };
            count.ok_or(PrivatePublishError::TooManyEvents)?
        }
        Record::Cancelled(_)
        | Record::Deposited(_)
        | Record::Withdrawn(_)
        | Record::Rejected { .. } => 1,
        Record::Binding { .. } | Record::MarketChanged { .. } => 0,
    };
    u32::try_from(count).map_err(|_| PrivatePublishError::TooManyEvents)
}

fn visit_spot_placement(
    placed: &PlacedRecord,
    spot: SpotPlacement,
    mut emit: impl FnMut(AccountEvent),
) {
    emit(AccountEvent::Reserved {
        account_id: placed.account.0,
        order_venue_id: placed.order_id.venue.0,
        order_sequence: placed.order_id.sequence,
        reservation_id: spot.reservation_id.0,
        asset_id: spot.reserved_asset.0,
        amount: spot.reserved_amount,
    });
    for fill in &placed.fills {
        let quote = quote_amount(fill.price, fill.quantity);
        let (taker_debit_asset, taker_debit, taker_credit_asset, taker_credit) =
            settlement(&spot, placed.side, fill.quantity, quote);
        let maker_side = opposite(placed.side);
        let (maker_debit_asset, maker_debit, maker_credit_asset, maker_credit) =
            settlement(&spot, maker_side, fill.quantity, quote);
        emit(AccountEvent::Fill {
            account_id: fill.maker_account.0,
            order_venue_id: fill.maker_order_id.venue.0,
            order_sequence: fill.maker_order_id.sequence,
            counterparty_venue_id: placed.order_id.venue.0,
            counterparty_order_sequence: placed.order_id.sequence,
            market_id: placed.market_id.0,
            side: wire_side(maker_side),
            liquidity: LiquidityRole::Maker,
            debited_asset_id: maker_debit_asset,
            debited_amount: maker_debit,
            credited_asset_id: maker_credit_asset,
            credited_amount: maker_credit,
            price: fill.price,
            quantity: fill.quantity,
            executed_at_millis: placed.executed_at_millis,
        });
        emit(AccountEvent::Fill {
            account_id: placed.account.0,
            order_venue_id: placed.order_id.venue.0,
            order_sequence: placed.order_id.sequence,
            counterparty_venue_id: fill.maker_order_id.venue.0,
            counterparty_order_sequence: fill.maker_order_id.sequence,
            market_id: placed.market_id.0,
            side: wire_side(placed.side),
            liquidity: LiquidityRole::Taker,
            debited_asset_id: taker_debit_asset,
            debited_amount: taker_debit,
            credited_asset_id: taker_credit_asset,
            credited_amount: taker_credit,
            price: fill.price,
            quantity: fill.quantity,
            executed_at_millis: placed.executed_at_millis,
        });
    }
    if let Some(amount) = spot.taker_release {
        emit(AccountEvent::Released {
            account_id: placed.account.0,
            order_venue_id: placed.order_id.venue.0,
            order_sequence: placed.order_id.sequence,
            reservation_id: spot.reservation_id.0,
            asset_id: spot.reserved_asset.0,
            amount,
        });
    }
}

fn settlement(
    spot: &SpotPlacement,
    side: OrderSide,
    quantity: u64,
    quote: Amount,
) -> (u32, Amount, u32, Amount) {
    match side {
        OrderSide::Buy => (
            spot.quote_asset.0,
            quote,
            spot.base_asset.0,
            Amount::from(quantity),
        ),
        OrderSide::Sell => (
            spot.base_asset.0,
            Amount::from(quantity),
            spot.quote_asset.0,
            quote,
        ),
    }
}

fn opposite(side: OrderSide) -> OrderSide {
    match side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    }
}

fn wire_side(side: OrderSide) -> wire::Side {
    match side {
        OrderSide::Buy => wire::Side::Buy,
        OrderSide::Sell => wire::Side::Sell,
    }
}
