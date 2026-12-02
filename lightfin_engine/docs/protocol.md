# Lightfin trusted gateway protocol

Lightfin receives already-authorized commands from a venue gateway. This is
not a public API: authentication, entitlement checks, rate limits, REST,
WebSocket, and FIX are the venue's responsibility.

## Venue contract

- The venue assigns every gateway session a stable non-zero `venue_id`.
- A venue persists its next command sequence and never reuses a
  `(venue_id, sequence)` for different command bytes.
- Sequences start at one and increase by exactly one.
- A message never spans datagrams. Fragmentation is forbidden; packing
  several complete messages into one datagram is allowed (see
  [Packing](#packing)).
- A venue may pipeline commands. Lightfin does not buffer or reorder a gap:
  commands after a gap receive `NotApplied { expected_sequence }` and the
  venue retransmits from that sequence.
- A venue retains every unacknowledged command until it receives a durable
  `Committed` response.
- A timeout is not evidence of failure. The venue retransmits the identical
  command; Lightfin's durable command identity makes this idempotent.
- Health and balance requests are unsequenced and do not participate in
  command ordering.

The network is trusted. The protocol contains no authentication, encryption,
entitlements, or user-facing identifiers.

## Framing

Every integer is little-endian. The 24-byte common header is:

| Offset | Size | Field |
| ---: | ---: | --- |
| 0 | 4 | ASCII magic `LTFN` |
| 4 | 2 | Protocol version |
| 6 | 2 | Message kind |
| 8 | 2 | Payload length |
| 10 | 2 | Flags; must be zero in version 2 |
| 12 | 4 | Venue id |
| 16 | 8 | Command sequence |

Unknown versions, kinds, flags, enum values, non-zero reserved fields, and
incorrect lengths fail closed. Commands, responses, and public events remain
below 128 bytes; the largest private event is below 192 bytes. Both are well
below a normal Ethernet MTU.

### Packing

The current protocol version is 2. A datagram carries one or more complete
messages back to back, each self-delimiting through its header's payload
length, up to 1400 bytes in total (`MAX_PACKED_DATAGRAM_LEN`, below a 1500-byte
MTU after IP and UDP headers). Packing is optional for senders: a datagram
holding exactly one message is valid. Lightfin packs the responses it sends
to one destination in a flush, and processes the messages of a received
datagram in order, as if each had arrived alone. Packing removes the
per-message syscall, which is the dominant cost at high command rates.

A datagram whose trailing bytes do not form a complete message (a short
header, bad magic, or a payload length running past the end) ends there:
the messages before it are processed and the remainder is counted as
malformed. A message that is well framed but fails to decode is counted as
malformed and processing continues with the next one.

Order identifiers are `(venue_id, order_sequence)`. Keeping the venue id in
the common header makes the common place-order frame exactly 64 bytes.
Lightfin stamps the acceptance time at ingress rather than trusting a remote
clock or spending eight bytes on it in every place command.

## Durability

`Committed` means the command's complete state transition is present in the
Lightfin WAL. Lightfin may apply later commands while a group fsync is in
flight, but it does not publish their private outcome or public market event
before the corresponding record becomes durable.

Transport receipt, socket writability, and an absent response carry no
business meaning.

## Public market-data exhaust

Public events use the same fixed header followed by a stream epoch, packet
sequence, WAL sequence, and event index. The packet sequence is contiguous
within one publisher epoch and makes multicast loss immediately visible. A
new epoch means the publisher restarted; consumers obtain a new snapshot and
resume rather than comparing packet sequences across epochs.

`(wal_sequence, event_index)` is the stable recovery coordinate. It avoids
false gaps when a private funding command or rejection produces no public
event. Events are emitted only after their source WAL record is durable.

The feed contains trades, newly resting orders, and cancellations. It never
contains account ids, balances, holds, or private rejection details. UDP
multicast remains best effort; consumers recover through a separately served
snapshot and WAL-derived replay stream.

`Engine::market_snapshot(market_id)` supplies that bootstrap snapshot at an
exact durable WAL sequence. It contains public order ids, prices, and
remaining quantities, with bids and asks in price/time priority and no account
or reservation data. Resume public replay with
`RecoveryCursor::after_record(sequence)`. The embedding venue chooses the
reliable snapshot and replay transport, such as HTTP or gRPC.

## Private account state plane

The private feed is the durable source for a venue-owned balance and execution
projection. It contains account ids and must only be sent to trusted venue
infrastructure. Each event is one of:

- `Reserved`: move `amount` from available to reserved for an order;
- `Released`: move `amount` from reserved back to available;
- `Fill`: debit the stated asset and amount from reserved, credit the stated
  asset and amount to available, and record the account's maker/taker
  execution report;
- `Funding`: add a deposit to available or subtract a withdrawal from it.

Private frames carry `stream_epoch`, contiguous `packet_sequence`,
`wal_sequence`, `event_index`, and `event_count`. Every event with the same WAL
sequence is one ACID engine transition. A projection buffers all
`event_count` indexes and applies them in one database transaction, recording
the coordinates as its idempotency key. It must never expose a partially
applied WAL record.

Live private events are emitted only after their source record is durable.
`visit_private_events` is the canonical record visitor used by both live
publication and `replay_private_events`, so recovery cannot reinterpret a
transition differently. UDP remains best effort: a packet-sequence gap causes
the consumer to stop applying live data and recover over a reliable channel.

For bootstrap or repair, `Engine::account_snapshot(account)` returns every
non-zero asset balance plus the account's open orders and exact remaining
reservations, tagged with one durable WAL sequence. Resume private replay with
`RecoveryCursor::after_record(sequence)`.
`Engine::durable_balance` and the unsequenced UDP balance request provide the
same durable point-in-time guarantee for one account/asset pair. They return
`EngineUnavailable` rather than exposing applied-but-not-yet-fsynced state.

The normal user read path should be the venue's projection, not a synchronous
query against Lightfin's single writer. Snapshots and direct balance queries
exist for bootstrap, reconciliation, and gap repair.

## Runtime integration

`lightfin-transport::UdpServer` owns one engine and one non-blocking UDP
socket. The embedding process repeatedly calls `poll(now_millis)` on its
chosen pinned thread and decides whether to busy-spin, yield, or park when no
work arrives. A poll drains a bounded receive batch and then releases every
response whose WAL sequence has become durable.

Long-running processes call `UdpServer::checkpoint` to snapshot the engine and
compact covered WAL segments without bypassing the server's command and event
ordering. Any acknowledgements or events made durable by that call remain
queued until the next `poll`.

The pending-response arena is allocated at startup and bounded. When it is
full, new commands are not applied and receive `EngineUnavailable`; venues
retry them unchanged. A UDP send failure may drop an acknowledgement because
the identical retry recovers the durable outcome.

`MarketDataPublisher` accepts either a multicast or unicast destination.
`PrivateDataPublisher` serves the trusted private projection. Each stream
epoch must change on publisher restart. Live publication and replay derive
events through their respective canonical record visitors; WAL replay is
intentionally cold-path and allocation-tolerant.
