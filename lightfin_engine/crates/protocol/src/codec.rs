use super::*;
use lightfin_sbe as sbe;
use sbe::{ReadBuf, WriteBuf, message_header_codec::MessageHeaderDecoder};

const LENGTH_PREFIX: usize = 4;
const BODY_OFFSET: usize = LENGTH_PREFIX + sbe::message_header_codec::ENCODED_LENGTH;

pub fn frame_len(input: &[u8]) -> Result<usize, CodecError> {
    let prefix = input.first_chunk::<4>().ok_or(CodecError::InvalidLength)?;
    let n = u32::from_le_bytes(*prefix) as usize;
    if n < BODY_OFFSET || n > input.len() {
        return Err(CodecError::InvalidLength);
    }
    Ok(n)
}

fn header(input: &[u8]) -> Result<MessageHeaderDecoder<ReadBuf<'_>>, CodecError> {
    if frame_len(input)? != input.len() {
        return Err(CodecError::InvalidLength);
    }
    let h = MessageHeaderDecoder::default().wrap(ReadBuf::new(input), LENGTH_PREFIX);
    if h.schema_id() != sbe::SBE_SCHEMA_ID {
        return Err(CodecError::WrongSchema(h.schema_id()));
    }
    if h.version() != sbe::SBE_SCHEMA_VERSION {
        return Err(CodecError::UnsupportedVersion(h.version()));
    }
    if usize::from(h.block_length()) + BODY_OFFSET != input.len() {
        return Err(CodecError::InvalidLength);
    }
    Ok(h)
}

// The generated accessors assume a complete fixed block. Validate before wrapping it.
macro_rules! decoder {
    ($h:ident, $module:ident, $ty:ident) => {{
        if $h.block_length() != sbe::$module::SBE_BLOCK_LENGTH {
            return Err(CodecError::InvalidLength);
        }
        sbe::$module::$ty::default().header($h, LENGTH_PREFIX)
    }};
}

macro_rules! encode {
    ($output:ident, $module:ident, $ty:ident, |$e:ident| $body:block) => {{
        let n = BODY_OFFSET + usize::from(sbe::$module::SBE_BLOCK_LENGTH);
        let bytes = $output.get_mut(..n).ok_or(CodecError::BufferTooSmall)?;
        bytes[..LENGTH_PREFIX].copy_from_slice(&(n as u32).to_le_bytes());
        let mut $e = sbe::$module::$ty::default().wrap(WriteBuf::new(bytes), BODY_OFFSET)
            .header(LENGTH_PREFIX).parent().expect("attached header");
        $body
        Ok(n)
    }}
}

fn put_market<'a, P: sbe::Writer<'a> + Default>(
    mut field: sbe::market_definition_codec::MarketDefinitionEncoder<P>,
    v: MarketDefinition,
) -> Result<(), CodecError> {
    market_name(&v.symbol)?;
    field.market_id(v.market_id);
    field.symbol(&v.symbol);
    field.tick_size(v.tick_size);
    field.lot_size(v.lot_size);
    field.min_order_size(v.min_order_size);
    field.max_order_quantity(v.max_order_quantity);
    field.min_price(v.min_price);
    field.max_price(v.max_price);
    field.max_orders(v.max_orders);
    field.max_price_levels(v.max_price_levels);
    Ok(())
}

fn market<'a, P: sbe::Reader<'a> + sbe::ActingVersion + Default>(
    field: sbe::market_definition_codec::MarketDefinitionDecoder<P>,
) -> Result<MarketDefinition, CodecError> {
    let definition = MarketDefinition {
        market_id: field.market_id(),
        symbol: field.symbol(),
        tick_size: field.tick_size(),
        lot_size: field.lot_size(),
        min_order_size: field.min_order_size(),
        max_order_quantity: field.max_order_quantity(),
        min_price: field.min_price(),
        max_price: field.max_price(),
        max_orders: field.max_orders(),
        max_price_levels: field.max_price_levels(),
    };
    market_name(&definition.symbol)?;
    Ok(definition)
}

fn boolean(value: sbe::boolean::Boolean) -> Result<bool, CodecError> {
    match value {
        sbe::boolean::Boolean::True => Ok(true),
        sbe::boolean::Boolean::False => Ok(false),
        _ => Err(CodecError::InvalidField),
    }
}

fn address(family: u8, port: u16, bytes: [u8; 16]) -> Result<Option<SocketAddr>, CodecError> {
    let ip = match family {
        0 if port == 0 && bytes == [0; 16] => return Ok(None),
        4 if bytes[4..] == [0; 12] => {
            IpAddr::V4(Ipv4Addr::new(bytes[0], bytes[1], bytes[2], bytes[3]))
        }
        6 => IpAddr::V6(Ipv6Addr::from(bytes)),
        _ => return Err(CodecError::InvalidField),
    };
    Ok(Some(SocketAddr::new(ip, port)))
}

pub fn encode_request(frame: &Frame<Request>, output: &mut [u8]) -> Result<usize, CodecError> {
    match frame.message {
        Request::Place(v) => encode!(output, place_codec, PlaceEncoder, |e| {
            e.venue_id(frame.venue_id);
            e.sequence(frame.sequence);
            e.order_sequence(v.order_sequence);
            e.account_id(v.account_id);
            e.market_id(v.market_id);
            e.side((v.side as u8).into());
            e.order_type((v.order_type as u8).into());
            e.time_in_force((v.time_in_force as u8).into());
            e.post_only((v.post_only as u8).into());
            e.self_trade_prevention((v.self_trade_prevention as u8).into());
            e.padding(0);
            e.price(v.price);
            e.quantity(v.quantity);
        }),
        Request::Cancel(v) => encode!(output, cancel_codec, CancelEncoder, |e| {
            e.venue_id(frame.venue_id);
            e.sequence(frame.sequence);
            e.order_sequence(v.order_sequence);
            e.account_id(v.account_id);
        }),
        Request::Amend(v) => encode!(output, amend_codec, AmendEncoder, |e| {
            e.venue_id(frame.venue_id);
            e.sequence(frame.sequence);
            e.order_sequence(v.order_sequence);
            e.account_id(v.account_id);
            e.price(v.price);
            e.quantity(v.quantity);
            e.post_only((v.post_only as u8).into());
            e.self_trade_prevention((v.self_trade_prevention as u8).into());
        }),
        Request::ListMarket(v) => encode!(output, list_market_codec, ListMarketEncoder, |e| {
            e.venue_id(frame.venue_id);
            e.sequence(frame.sequence);
            put_market(e.definition_encoder(), v)?;
        }),
        Request::SetMarketStatus { market_id, status } => encode!(
            output,
            set_market_status_codec,
            SetMarketStatusEncoder,
            |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.market_id(market_id);
                e.status((status as u8).into());
            }
        ),
        Request::Health => encode!(output, health_request_codec, HealthRequestEncoder, |e| {
            e.venue_id(frame.venue_id);
            e.sequence(frame.sequence);
        }),
    }
}
pub fn decode_request(input: &[u8]) -> Result<Frame<Request>, CodecError> {
    let h = header(input)?;
    match h.template_id() {
        sbe::place_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, place_codec, PlaceDecoder);
            if d.padding() != 0 {
                return Err(CodecError::InvalidField);
            }
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Request::Place(PlaceOrder {
                    order_sequence: d.order_sequence(),
                    account_id: d.account_id(),
                    market_id: d.market_id(),
                    side: Side::try_from(d.side() as u8)?,
                    order_type: OrderType::try_from(d.order_type() as u8)?,
                    time_in_force: TimeInForce::try_from(d.time_in_force() as u8)?,
                    post_only: boolean(d.post_only())?,
                    self_trade_prevention: boolean(d.self_trade_prevention())?,
                    price: d.price(),
                    quantity: d.quantity(),
                }),
            })
        }
        sbe::cancel_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, cancel_codec, CancelDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Request::Cancel(CancelOrder {
                    order_sequence: d.order_sequence(),
                    account_id: d.account_id(),
                }),
            })
        }
        sbe::health_request_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, health_request_codec, HealthRequestDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Request::Health,
            })
        }
        sbe::amend_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, amend_codec, AmendDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Request::Amend(AmendOrder {
                    order_sequence: d.order_sequence(),
                    account_id: d.account_id(),
                    price: d.price(),
                    quantity: d.quantity(),
                    post_only: boolean(d.post_only())?,
                    self_trade_prevention: boolean(d.self_trade_prevention())?,
                }),
            })
        }
        sbe::list_market_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, list_market_codec, ListMarketDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Request::ListMarket(market(d.definition_decoder())?),
            })
        }
        sbe::set_market_status_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, set_market_status_codec, SetMarketStatusDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Request::SetMarketStatus {
                    market_id: d.market_id(),
                    status: MarketStatus::try_from(d.status() as u8)?,
                },
            })
        }
        kind => Err(CodecError::UnsupportedMessage(kind)),
    }
}

pub fn encode_response(frame: &Frame<Response>, output: &mut [u8]) -> Result<usize, CodecError> {
    match frame.message {
        Response::Committed {
            wal_sequence,
            outcome:
                Outcome::Placed {
                    order_sequence,
                    filled_quantity,
                    resting_quantity,
                    disposition,
                },
        } => encode!(
            output,
            committed_placed_codec,
            CommittedPlacedEncoder,
            |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.wal_sequence(wal_sequence);
                e.order_sequence(order_sequence);
                e.filled_quantity(filled_quantity);
                e.resting_quantity(resting_quantity);
                e.disposition((disposition as u8).into());
            }
        ),
        Response::Committed {
            wal_sequence,
            outcome:
                Outcome::Cancelled {
                    order_sequence,
                    cancelled_quantity,
                },
        } => encode!(
            output,
            committed_venue_cancelled_codec,
            CommittedVenueCancelledEncoder,
            |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.wal_sequence(wal_sequence);
                e.order_sequence(order_sequence);
                e.cancelled_quantity(cancelled_quantity);
            }
        ),
        Response::Committed {
            wal_sequence,
            outcome:
                Outcome::Amended {
                    order_sequence,
                    previous_quantity,
                    filled_quantity,
                    resting_quantity,
                    priority_retained,
                },
        } => encode!(
            output,
            committed_amended_codec,
            CommittedAmendedEncoder,
            |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.wal_sequence(wal_sequence);
                e.order_sequence(order_sequence);
                e.previous_quantity(previous_quantity);
                e.filled_quantity(filled_quantity);
                e.resting_quantity(resting_quantity);
                e.priority_retained((priority_retained as u8).into());
            }
        ),
        Response::Committed {
            wal_sequence,
            outcome: Outcome::Rejected { reason, detail },
        } => encode!(
            output,
            committed_rejected_codec,
            CommittedRejectedEncoder,
            |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.wal_sequence(wal_sequence);
                e.reason((reason as u8).into());
                e.detail(detail);
            }
        ),
        Response::Committed {
            wal_sequence,
            outcome: Outcome::MarketChanged { market_id, status },
        } => encode!(
            output,
            committed_market_changed_codec,
            CommittedMarketChangedEncoder,
            |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.wal_sequence(wal_sequence);
                e.market_id(market_id);
                e.status((status as u8).into());
            }
        ),
        Response::NotApplied { expected_sequence } => {
            encode!(output, not_applied_codec, NotAppliedEncoder, |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.expected_sequence(expected_sequence);
            })
        }
        Response::NotLeader { term, leader } => {
            encode!(output, not_leader_codec, NotLeaderEncoder, |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.term(term);
                match leader.map(|a| (a.ip(), a.port())) {
                    None => {
                        e.address_family(0).port(0).address(&[0; 16]);
                    }
                    Some((IpAddr::V4(ip), port)) => {
                        e.address_family(4)
                            .port(port)
                            .address_zero_padded(&ip.octets());
                    }
                    Some((IpAddr::V6(ip), port)) => {
                        e.address_family(6).port(port).address(&ip.octets());
                    }
                }
            })
        }
        Response::Health(v) => encode!(output, health_response_codec, HealthResponseEncoder, |e| {
            e.venue_id(frame.venue_id);
            e.sequence(frame.sequence);
            e.ready((v.ready as u8).into());
            e.poisoned((v.poisoned as u8).into());
            e.is_leader((v.is_leader as u8).into());
            e.poisoned_sequence(v.poisoned_sequence);
            e.applied_through(v.applied_through);
            e.committed_through(v.committed_through);
            e.durable_through(v.durable_through);
            e.wal_write_failures(v.wal_write_failures);
            e.wal_queue_rejections(v.wal_queue_rejections);
            e.wal_flushes(v.wal_flushes);
            e.term(v.term);
            e.leader_id(v.leader_id);
        }),
        Response::ProtocolError(v) => {
            encode!(output, protocol_error_codec, ProtocolErrorEncoder, |e| {
                e.venue_id(frame.venue_id);
                e.sequence(frame.sequence);
                e.code((v as u8).into());
            })
        }
    }
}
pub fn decode_response(input: &[u8]) -> Result<Frame<Response>, CodecError> {
    let h = header(input)?;
    match h.template_id() {
        sbe::committed_placed_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, committed_placed_codec, CommittedPlacedDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::Committed {
                    wal_sequence: d.wal_sequence(),
                    outcome: Outcome::Placed {
                        order_sequence: d.order_sequence(),
                        filled_quantity: d.filled_quantity(),
                        resting_quantity: d.resting_quantity(),
                        disposition: Disposition::try_from(d.disposition() as u8)?,
                    },
                },
            })
        }
        sbe::committed_venue_cancelled_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(
                h,
                committed_venue_cancelled_codec,
                CommittedVenueCancelledDecoder
            );
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::Committed {
                    wal_sequence: d.wal_sequence(),
                    outcome: Outcome::Cancelled {
                        order_sequence: d.order_sequence(),
                        cancelled_quantity: d.cancelled_quantity(),
                    },
                },
            })
        }
        sbe::committed_amended_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, committed_amended_codec, CommittedAmendedDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::Committed {
                    wal_sequence: d.wal_sequence(),
                    outcome: Outcome::Amended {
                        order_sequence: d.order_sequence(),
                        previous_quantity: d.previous_quantity(),
                        filled_quantity: d.filled_quantity(),
                        resting_quantity: d.resting_quantity(),
                        priority_retained: boolean(d.priority_retained())?,
                    },
                },
            })
        }
        sbe::committed_rejected_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, committed_rejected_codec, CommittedRejectedDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::Committed {
                    wal_sequence: d.wal_sequence(),
                    outcome: Outcome::Rejected {
                        reason: RejectionCode::try_from(d.reason() as u8)?,
                        detail: d.detail(),
                    },
                },
            })
        }
        sbe::not_applied_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, not_applied_codec, NotAppliedDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::NotApplied {
                    expected_sequence: d.expected_sequence(),
                },
            })
        }
        sbe::not_leader_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, not_leader_codec, NotLeaderDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::NotLeader {
                    term: d.term(),
                    leader: address(d.address_family(), d.port(), d.address())?,
                },
            })
        }
        sbe::health_response_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, health_response_codec, HealthResponseDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::Health(EngineHealth {
                    ready: boolean(d.ready())?,
                    poisoned: boolean(d.poisoned())?,
                    is_leader: boolean(d.is_leader())?,
                    poisoned_sequence: d.poisoned_sequence(),
                    applied_through: d.applied_through(),
                    committed_through: d.committed_through(),
                    durable_through: d.durable_through(),
                    wal_write_failures: d.wal_write_failures(),
                    wal_queue_rejections: d.wal_queue_rejections(),
                    wal_flushes: d.wal_flushes(),
                    term: d.term(),
                    leader_id: d.leader_id(),
                }),
            })
        }
        sbe::protocol_error_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, protocol_error_codec, ProtocolErrorDecoder);
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::ProtocolError(ProtocolErrorCode::try_from(d.code() as u8)?),
            })
        }
        sbe::committed_market_changed_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(
                h,
                committed_market_changed_codec,
                CommittedMarketChangedDecoder
            );
            Ok(Frame {
                venue_id: d.venue_id(),
                sequence: d.sequence(),
                message: Response::Committed {
                    wal_sequence: d.wal_sequence(),
                    outcome: Outcome::MarketChanged {
                        market_id: d.market_id(),
                        status: MarketStatus::try_from(d.status() as u8)?,
                    },
                },
            })
        }
        kind => Err(CodecError::UnsupportedMessage(kind)),
    }
}

pub fn encode_event(frame: &EventFrame, output: &mut [u8]) -> Result<usize, CodecError> {
    match frame.event {
        MarketEvent::OrderAmended {
            market_id,
            side,
            order_venue_id,
            order_sequence,
            price,
            previous_quantity,
            resting_quantity,
            priority_retained,
        } => encode!(output, order_amended_codec, OrderAmendedEncoder, |e| {
            e.stream_epoch(frame.stream_epoch);
            e.packet_sequence(frame.packet_sequence);
            e.wal_sequence(frame.wal_sequence);
            e.event_index(frame.event_index);
            e.market_id(market_id);
            e.side((side as u8).into());
            e.order_venue_id(order_venue_id);
            e.order_sequence(order_sequence);
            e.price(price);
            e.previous_quantity(previous_quantity);
            e.resting_quantity(resting_quantity);
            e.priority_retained((priority_retained as u8).into());
        }),
        MarketEvent::MarketListed(definition) => {
            encode!(output, market_listed_codec, MarketListedEncoder, |e| {
                e.stream_epoch(frame.stream_epoch);
                e.packet_sequence(frame.packet_sequence);
                e.wal_sequence(frame.wal_sequence);
                e.event_index(frame.event_index);
                put_market(e.definition_encoder(), definition)?;
            })
        }
        MarketEvent::MarketStatusChanged { market_id, status } => encode!(
            output,
            market_status_changed_codec,
            MarketStatusChangedEncoder,
            |e| {
                e.stream_epoch(frame.stream_epoch);
                e.packet_sequence(frame.packet_sequence);
                e.wal_sequence(frame.wal_sequence);
                e.event_index(frame.event_index);
                e.market_id(market_id);
                e.status((status as u8).into());
            }
        ),
        MarketEvent::Trade {
            market_id,
            aggressor_side,
            maker_venue_id,
            maker_order_sequence,
            taker_venue_id,
            taker_order_sequence,
            price,
            quantity,
            maker_remaining_quantity,
            executed_at_millis,
        } => encode!(output, trade_codec, TradeEncoder, |e| {
            e.stream_epoch(frame.stream_epoch);
            e.packet_sequence(frame.packet_sequence);
            e.wal_sequence(frame.wal_sequence);
            e.event_index(frame.event_index);
            e.market_id(market_id);
            e.aggressor_side((aggressor_side as u8).into());
            e.maker_venue_id(maker_venue_id);
            e.maker_order_sequence(maker_order_sequence);
            e.taker_venue_id(taker_venue_id);
            e.taker_order_sequence(taker_order_sequence);
            e.price(price);
            e.quantity(quantity);
            e.maker_remaining_quantity(maker_remaining_quantity);
            e.executed_at_millis(executed_at_millis);
        }),
        MarketEvent::OrderRested {
            market_id,
            side,
            order_venue_id,
            order_sequence,
            price,
            quantity,
        } => encode!(output, order_rested_codec, OrderRestedEncoder, |e| {
            e.stream_epoch(frame.stream_epoch);
            e.packet_sequence(frame.packet_sequence);
            e.wal_sequence(frame.wal_sequence);
            e.event_index(frame.event_index);
            e.market_id(market_id);
            e.side((side as u8).into());
            e.order_venue_id(order_venue_id);
            e.order_sequence(order_sequence);
            e.price(price);
            e.quantity(quantity);
        }),
        MarketEvent::OrderCancelled {
            market_id,
            order_venue_id,
            order_sequence,
            cancelled_quantity,
        } => encode!(output, order_cancelled_codec, OrderCancelledEncoder, |e| {
            e.stream_epoch(frame.stream_epoch);
            e.packet_sequence(frame.packet_sequence);
            e.wal_sequence(frame.wal_sequence);
            e.event_index(frame.event_index);
            e.market_id(market_id);
            e.order_venue_id(order_venue_id);
            e.order_sequence(order_sequence);
            e.cancelled_quantity(cancelled_quantity);
        }),
    }
}
pub fn decode_event(input: &[u8]) -> Result<EventFrame, CodecError> {
    let h = header(input)?;
    match h.template_id() {
        sbe::trade_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, trade_codec, TradeDecoder);
            Ok(EventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event: MarketEvent::Trade {
                    market_id: d.market_id(),
                    aggressor_side: Side::try_from(d.aggressor_side() as u8)?,
                    maker_venue_id: d.maker_venue_id(),
                    maker_order_sequence: d.maker_order_sequence(),
                    taker_venue_id: d.taker_venue_id(),
                    taker_order_sequence: d.taker_order_sequence(),
                    price: d.price(),
                    quantity: d.quantity(),
                    maker_remaining_quantity: d.maker_remaining_quantity(),
                    executed_at_millis: d.executed_at_millis(),
                },
            })
        }
        sbe::order_rested_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, order_rested_codec, OrderRestedDecoder);
            Ok(EventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event: MarketEvent::OrderRested {
                    market_id: d.market_id(),
                    side: Side::try_from(d.side() as u8)?,
                    order_venue_id: d.order_venue_id(),
                    order_sequence: d.order_sequence(),
                    price: d.price(),
                    quantity: d.quantity(),
                },
            })
        }
        sbe::order_cancelled_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, order_cancelled_codec, OrderCancelledDecoder);
            Ok(EventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event: MarketEvent::OrderCancelled {
                    market_id: d.market_id(),
                    order_venue_id: d.order_venue_id(),
                    order_sequence: d.order_sequence(),
                    cancelled_quantity: d.cancelled_quantity(),
                },
            })
        }
        sbe::order_amended_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, order_amended_codec, OrderAmendedDecoder);
            Ok(EventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event: MarketEvent::OrderAmended {
                    market_id: d.market_id(),
                    side: Side::try_from(d.side() as u8)?,
                    order_venue_id: d.order_venue_id(),
                    order_sequence: d.order_sequence(),
                    price: d.price(),
                    previous_quantity: d.previous_quantity(),
                    resting_quantity: d.resting_quantity(),
                    priority_retained: boolean(d.priority_retained())?,
                },
            })
        }
        sbe::market_listed_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, market_listed_codec, MarketListedDecoder);
            Ok(EventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event: MarketEvent::MarketListed(market(d.definition_decoder())?),
            })
        }
        sbe::market_status_changed_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, market_status_changed_codec, MarketStatusChangedDecoder);
            Ok(EventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event: MarketEvent::MarketStatusChanged {
                    market_id: d.market_id(),
                    status: MarketStatus::try_from(d.status() as u8)?,
                },
            })
        }
        kind => Err(CodecError::UnsupportedMessage(kind)),
    }
}

pub fn encode_private_event(
    frame: &PrivateEventFrame,
    output: &mut [u8],
) -> Result<usize, CodecError> {
    match frame.event {
        AccountEvent::VenueExecution {
            fill_index,
            market_id,
            maker_venue_id,
            maker_order_sequence,
            maker_account_id,
            taker_venue_id,
            taker_order_sequence,
            taker_account_id,
            aggressor_side,
            price,
            quantity,
            maker_remaining_quantity,
            executed_at_millis,
        } => encode!(output, venue_execution_codec, VenueExecutionEncoder, |e| {
            e.stream_epoch(frame.stream_epoch);
            e.packet_sequence(frame.packet_sequence);
            e.wal_sequence(frame.wal_sequence);
            e.event_index(frame.event_index);
            e.event_count(frame.event_count);
            e.fill_index(fill_index);
            e.market_id(market_id);
            e.maker_venue_id(maker_venue_id);
            e.maker_order_sequence(maker_order_sequence);
            e.maker_account_id(maker_account_id);
            e.taker_venue_id(taker_venue_id);
            e.taker_order_sequence(taker_order_sequence);
            e.taker_account_id(taker_account_id);
            e.aggressor_side((aggressor_side as u8).into());
            e.price(price);
            e.quantity(quantity);
            e.maker_remaining_quantity(maker_remaining_quantity);
            e.executed_at_millis(executed_at_millis);
        }),
        AccountEvent::VenueOrderPlaced {
            venue_id,
            command_sequence,
            order_sequence,
            account_id,
            market_id,
            side,
            price,
            filled_quantity,
            resting_quantity,
            disposition,
            order_venue_id,
        } => encode!(
            output,
            venue_order_placed_codec,
            VenueOrderPlacedEncoder,
            |e| {
                e.stream_epoch(frame.stream_epoch);
                e.packet_sequence(frame.packet_sequence);
                e.wal_sequence(frame.wal_sequence);
                e.event_index(frame.event_index);
                e.event_count(frame.event_count);
                e.venue_id(venue_id);
                e.command_sequence(command_sequence);
                e.order_sequence(order_sequence);
                e.account_id(account_id);
                e.market_id(market_id);
                e.side((side as u8).into());
                e.price(price);
                e.filled_quantity(filled_quantity);
                e.resting_quantity(resting_quantity);
                e.disposition((disposition as u8).into());
                e.order_venue_id(order_venue_id);
            }
        ),
        AccountEvent::VenueOrderCancelled {
            venue_id,
            command_sequence,
            order_sequence,
            account_id,
            market_id,
            cancelled_quantity,
            order_venue_id,
        } => encode!(
            output,
            venue_order_cancelled_codec,
            VenueOrderCancelledEncoder,
            |e| {
                e.stream_epoch(frame.stream_epoch);
                e.packet_sequence(frame.packet_sequence);
                e.wal_sequence(frame.wal_sequence);
                e.event_index(frame.event_index);
                e.event_count(frame.event_count);
                e.venue_id(venue_id);
                e.command_sequence(command_sequence);
                e.order_sequence(order_sequence);
                e.account_id(account_id);
                e.market_id(market_id);
                e.cancelled_quantity(cancelled_quantity);
                e.order_venue_id(order_venue_id);
            }
        ),
        AccountEvent::VenueOrderAmended {
            venue_id,
            command_sequence,
            order_venue_id,
            order_sequence,
            account_id,
            market_id,
            side,
            price,
            previous_quantity,
            filled_quantity,
            resting_quantity,
            priority_retained,
        } => encode!(
            output,
            venue_order_amended_codec,
            VenueOrderAmendedEncoder,
            |e| {
                e.stream_epoch(frame.stream_epoch);
                e.packet_sequence(frame.packet_sequence);
                e.wal_sequence(frame.wal_sequence);
                e.event_index(frame.event_index);
                e.event_count(frame.event_count);
                e.venue_id(venue_id);
                e.command_sequence(command_sequence);
                e.order_venue_id(order_venue_id);
                e.order_sequence(order_sequence);
                e.account_id(account_id);
                e.market_id(market_id);
                e.side((side as u8).into());
                e.price(price);
                e.previous_quantity(previous_quantity);
                e.filled_quantity(filled_quantity);
                e.resting_quantity(resting_quantity);
                e.priority_retained((priority_retained as u8).into());
            }
        ),
        AccountEvent::CommandRejected {
            venue_id,
            command_sequence,
            reason,
            detail,
        } => encode!(
            output,
            command_rejected_codec,
            CommandRejectedEncoder,
            |e| {
                e.stream_epoch(frame.stream_epoch);
                e.packet_sequence(frame.packet_sequence);
                e.wal_sequence(frame.wal_sequence);
                e.event_index(frame.event_index);
                e.event_count(frame.event_count);
                e.venue_id(venue_id);
                e.command_sequence(command_sequence);
                e.reason((reason as u8).into());
                e.detail(detail);
            }
        ),
    }
}
pub fn decode_private_event(input: &[u8]) -> Result<PrivateEventFrame, CodecError> {
    let h = header(input)?;
    match h.template_id() {
        sbe::venue_execution_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, venue_execution_codec, VenueExecutionDecoder);
            if d.event_index() >= d.event_count() {
                return Err(CodecError::InvalidField);
            }
            Ok(PrivateEventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event_count: d.event_count(),
                event: AccountEvent::VenueExecution {
                    fill_index: d.fill_index(),
                    market_id: d.market_id(),
                    maker_venue_id: d.maker_venue_id(),
                    maker_order_sequence: d.maker_order_sequence(),
                    maker_account_id: d.maker_account_id(),
                    taker_venue_id: d.taker_venue_id(),
                    taker_order_sequence: d.taker_order_sequence(),
                    taker_account_id: d.taker_account_id(),
                    aggressor_side: Side::try_from(d.aggressor_side() as u8)?,
                    price: d.price(),
                    quantity: d.quantity(),
                    maker_remaining_quantity: d.maker_remaining_quantity(),
                    executed_at_millis: d.executed_at_millis(),
                },
            })
        }
        sbe::venue_order_placed_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, venue_order_placed_codec, VenueOrderPlacedDecoder);
            if d.event_index() >= d.event_count() {
                return Err(CodecError::InvalidField);
            }
            Ok(PrivateEventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event_count: d.event_count(),
                event: AccountEvent::VenueOrderPlaced {
                    venue_id: d.venue_id(),
                    command_sequence: d.command_sequence(),
                    order_sequence: d.order_sequence(),
                    account_id: d.account_id(),
                    market_id: d.market_id(),
                    side: Side::try_from(d.side() as u8)?,
                    price: d.price(),
                    filled_quantity: d.filled_quantity(),
                    resting_quantity: d.resting_quantity(),
                    disposition: Disposition::try_from(d.disposition() as u8)?,
                    order_venue_id: d.order_venue_id(),
                },
            })
        }
        sbe::venue_order_cancelled_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, venue_order_cancelled_codec, VenueOrderCancelledDecoder);
            if d.event_index() >= d.event_count() {
                return Err(CodecError::InvalidField);
            }
            Ok(PrivateEventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event_count: d.event_count(),
                event: AccountEvent::VenueOrderCancelled {
                    venue_id: d.venue_id(),
                    command_sequence: d.command_sequence(),
                    order_sequence: d.order_sequence(),
                    account_id: d.account_id(),
                    market_id: d.market_id(),
                    cancelled_quantity: d.cancelled_quantity(),
                    order_venue_id: d.order_venue_id(),
                },
            })
        }
        sbe::venue_order_amended_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, venue_order_amended_codec, VenueOrderAmendedDecoder);
            if d.event_index() >= d.event_count() {
                return Err(CodecError::InvalidField);
            }
            Ok(PrivateEventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event_count: d.event_count(),
                event: AccountEvent::VenueOrderAmended {
                    venue_id: d.venue_id(),
                    command_sequence: d.command_sequence(),
                    order_venue_id: d.order_venue_id(),
                    order_sequence: d.order_sequence(),
                    account_id: d.account_id(),
                    market_id: d.market_id(),
                    side: Side::try_from(d.side() as u8)?,
                    price: d.price(),
                    previous_quantity: d.previous_quantity(),
                    filled_quantity: d.filled_quantity(),
                    resting_quantity: d.resting_quantity(),
                    priority_retained: boolean(d.priority_retained())?,
                },
            })
        }
        sbe::command_rejected_codec::SBE_TEMPLATE_ID => {
            let d = decoder!(h, command_rejected_codec, CommandRejectedDecoder);
            if d.event_index() >= d.event_count() {
                return Err(CodecError::InvalidField);
            }
            Ok(PrivateEventFrame {
                stream_epoch: d.stream_epoch(),
                packet_sequence: d.packet_sequence(),
                wal_sequence: d.wal_sequence(),
                event_index: d.event_index(),
                event_count: d.event_count(),
                event: AccountEvent::CommandRejected {
                    venue_id: d.venue_id(),
                    command_sequence: d.command_sequence(),
                    reason: RejectionCode::try_from(d.reason() as u8)?,
                    detail: d.detail(),
                },
            })
        }
        kind => Err(CodecError::UnsupportedMessage(kind)),
    }
}
