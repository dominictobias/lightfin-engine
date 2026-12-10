# Lightfin trusted gateway protocol

Lightfin receives already-authorized commands from a venue gateway. This is
not a public API: authentication, entitlement checks, rate limits, REST,
WebSocket, and FIX are the venue's responsibility.

## Venue contract

- The venue assigns every gateway session a stable non-zero `venue_id` and
  configures its source IPs and command permissions on every engine node.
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
- Health requests are unsequenced.

## Gateway permissions

Configure a `[[gateway]]` entry for each sequencer in the venue TOML.

```toml
[[gateway]]
venue_id = 7
source_ips = ["192.0.2.17"]
permissions = ["trading"]
```

The numeric gateway `venue_id` identifies a command sequence stream.
The top-level string `venue_id` identifies the venue's durable history.
Each sequenced frame needs a configured ID, a matching UDP source IP, and
the permission for that request. Source ports can change between retries.

| Permission | Requests |
| --- | --- |
| `trading` | Place, cancel, and amend |
| `market_administration` | List markets and change market status |

Use separate source IPs and stream IDs for gateways with different privileges.
Processes sharing an IP share the grants for that address. Use a private
command network that enforces source IP ownership. Lightfin checks the UDP
source IP and the configured grants. Venue gateways enforce user entitlements.
Health probes are available from any source that can reach the command socket.

A denied request receives `ProtocolError { Unauthorized }` (7) from either
a leader or a follower. It leaves the sequence and WAL untouched and does
not return any previous receipt for that sequence. An empty gateway list
allows health probes only. Configure identical grants on all voters so they
enforce the same policy across failover. Grant changes take effect at process
startup and can use the existing WAL and sequence streams.

## Framing

The [Lightfin SBE schema](../schema/lightfin.xml) defines every command, acknowledgement, public market event and private account effect. It uses FIX Simple Binary Encoding with Lightfin application templates. A venue may generate its own bindings or use the [Rust](../../sdk/rust/README.md), [Go](../../sdk/go/README.md), or [JVM](../../sdk/jvm/README.md) venue SDK.

All integers are little-endian. Each UDP frame contains these fields.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | Total frame length including this prefix |
| 4 | 2 | SBE fixed block length |
| 6 | 2 | SBE template ID |
| 8 | 2 | SBE schema ID (77) |
| 10 | 2 | SBE schema version (3) |
| 12 | block length | Generated message body |

The four-byte length prefix is Lightfin UDP framing. Pass offset 4 to an SBE message-header accessor and offset 12 to a body accessor. All templates in this revision have fixed blocks. Validate the frame boundary, schema, version, template, exact block length, required enum values and reserved fields before acting on a frame. A place order uses 64 bytes including framing. Price and quantity are unsigned integers scaled by 1e8.

Command and reply bodies start with the venue ID and command sequence. A durable reply includes the original WAL sequence. A successful placement uses `CommittedPlaced`. Cancel uses `CommittedVenueCancelled` (111) with the cancelled quantity. Market lifecycle and rejected commands have their own committed reply templates. A `ProtocolError` is a separate session-level reply. In particular, `OutcomeExpired` means a prior result has aged out of the engine's deduplication window and requires reconciliation. A `NotLeader` redirect carries address family 0 (unknown), 4 or 6, a port and sixteen address bytes. IPv4 uses the first four bytes.

### Order prices

`Place.price` and `Amend.price` are scaled `uint64` fields and must be
strictly positive. For a market order, `Place.price` is the worst
acceptable execution price. A zero order price fails price validation with
`InvalidPrice`. An order price must be an exact tick multiple and fall
within any enabled inclusive collars. A zero market `minPrice` or
`maxPrice` disables that bound.

### Order work limits

One `Place` may inspect up to 256 crossing makers, including a maker that
triggers self-trade prevention. This caps a placement at 257 public events
and 257 private events. If the walk needs another maker or the encoded WAL
payload exceeds 8 KiB, the entire placement receives `CommittedRejected`
with reason `OrderWorkLimit` (18). The rejection consumes the command
sequence, and retries within the deduplication window return its original WAL
position. The same rule applies to GTC, IOC and fill-or-kill orders. These
budgets apply alongside the market's `max_order_quantity`.

### Atomic amendment

`Amend` (9) replaces the price and remaining quantity of an open order in
an active market. It uses a fresh command sequence and the existing order
sequence in the same gateway stream. The account must own the order. The
replacement keeps its order ID, market, and side, and is a GTC limit order
with the request's post-only and self-trade prevention flags.

`quantity` is the desired working quantity at sequencing time, before any
replacement fills. It excludes prior fills. Same-price reductions and
unchanged quantities retain FIFO priority. A price change or size increase
gains new priority if any quantity rests. The usual price, size, and maker
work limits apply. A business rejection leaves the original order and any
potential makers untouched. If self-trade prevention would halt the
replacement, the whole command is rejected with `WouldSelfTrade` (24), even
if the planner had already found fills against other accounts.

`CommittedAmended` (112) reports the original remaining quantity at
sequencing, the quantity filled by the replacement, the actual resting
quantity, and whether priority was retained. A zero resting quantity means
the replacement filled completely. Retrying the same command returns its
original committed outcome and WAL sequence within the deduplication window.
Update all voters and feed consumers to builds that support these templates
before submitting the first amendment.

### Packing

Send one or more complete frames back-to-back in a command-plane datagram, up to 1,400 bytes including the length prefixes. A packet fits 21 place orders. Walk every reply in each datagram. Several durable acknowledgements may arrive packed together even when the sender issued commands individually. Lightfin skips a well-delimited invalid frame and stops at a broken frame boundary.

Packing preserves independent sequencing and outcomes. When two orders
in one datagram commit, each has its own WAL record even if the orders
target different markets. [Multileg execution](derivatives-integration.md#trade-multiple-legs)

Live public and private feeds use the same datagram size and packing. Walk every frame in a feed datagram in order. Each event frame carries its own packet sequence, including when several events share a datagram.

## Durability

`Committed` means the command's complete state transition is present in the
Lightfin WAL. Lightfin may apply later commands while a group fsync is in
flight, but it does not publish their private outcome or public market event
before the corresponding record becomes durable.

Transport receipt, socket writability, and an absent response carry no
business meaning.

## Market lifecycle

`ListMarket` (`7`) opens a market with its ID, symbol, tick, lot,
minimum order size, risk limits and book capacities. The symbol is
zero-padded UTF-8, up to 24 bytes. Live listings support up to 1,000,000
order slots and 100,000 price levels per market. A listing takes effect
as `Active`. The venue defines assets and settlement outside Lightfin.

`SetMarketStatus` (`8`) targets an existing market. The allowed transitions
are `Active` to `Paused`, `Paused` to `Active`, and `Paused` to `Retired`.
Paused markets reject new orders and continue to accept cancellations of
resting orders. Retirement requires an empty book. The ID and symbol stay
reserved after retirement.

Both requests use the gateway's sequenced command stream and return
`CommittedMarketChanged` (`110`) with the market ID and resulting status
after commit. Market-specific rejections carry the market ID in `detail`.
A duplicate retry returns its original acknowledgement and WAL coordinate
within the command retention window.

## Public market-data exhaust

Public events use the same SBE framing followed by a stream epoch, packet
sequence, WAL sequence, and event index. The packet sequence is contiguous
within one publisher epoch. A jump signals missing frames. A new epoch
signals a publisher restart or leadership change. On either discontinuity,
resume recovery from the last applied WAL cursor in the same WAL history.

`(wal_sequence, event_index)` is the stable recovery coordinate. It avoids
false gaps when a rejection produces no public
event. Events are emitted only after their source WAL record is durable.

The feed contains trades, newly resting orders, cancellations, amendments,
`MarketListed` (`204`), and `MarketStatusChanged` (`205`). `MarketListed` carries the complete
definition of the newly active market. Both lifecycle messages have event index
zero and replay from the same committed record as live publication. UDP
multicast remains best effort; consumers recover through a separately served
snapshot and WAL-derived replay stream.

`OrderAmended` (206) follows any trades from the same WAL record. Update
the existing order to the reported price and resting quantity. When
`priorityRetained` is false, remove its old entry and insert any remainder
at the tail of the new price level. A zero resting quantity removes the
order. The event also reports the original remaining quantity.

`Engine::market_snapshot(market_id)` supplies that bootstrap snapshot at an
exact durable WAL sequence. It contains the market status, public order IDs,
prices, and remaining quantities, with bids and asks in price/time priority.
`Engine::market_catalog()` supplies the full set of market definitions and
statuses at a committed WAL sequence. Resume public replay with
`RecoveryCursor::after_record(sequence)`. The embedding venue chooses the
reliable snapshot and replay transport, such as HTTP or gRPC.

Get an `Engine::committed_log()` handle from the engine and clone it for a
recovery worker. `replay_public_batch` and `replay_private_batch` return a
bounded range of complete WAL records and the commit watermark captured for
that call. In a Raft cluster the watermark is the quorum commit index. Page
from `RecoveryCursor::after_record(batch.through)`, even if the batch had no
events. This advances past commands and Raft entries that produce no effects
on the selected feed. If replay returns `CursorUnavailable`, bootstrap the
public book from a fresh snapshot and resume from its completed record. For a
private execution projection, bridge the gap with retained committed events
or a reconciled venue checkpoint before resuming. [Derivatives reconciliation](derivatives-integration.md#recover-and-reconcile-after-a-gap-or-restart)

Open the live socket before requesting the snapshot. Use the WAL sequence of
the first received live event as the handoff point. Replay through at least
that entire record, then skip buffered live events covered by the applied
cursor. Check packet continuity on subsequent live events. On a gap or new
epoch, repeat the handoff from the durable cursor.

## Private account state plane

The private feed is the durable source for a venue-owned balance and execution
projection. It contains account ids and must only be sent to trusted venue
infrastructure. Each event is one of:

- `VenueExecution` (305) reports one fill with both participants, the
  maker remainder, and a `fill_index` that matches the public trade index.
- `VenueOrderPlaced` (306) reports the venue-cleared placement outcome
  after the record's executions. It includes the command and order IDs,
  filled quantity, resting quantity, and disposition.
- `VenueOrderCancelled` (307) reports the command and order IDs and the
  quantity removed from the venue-cleared book.
- `VenueOrderAmended` (309) follows any replacement executions. It reports
  the command and order IDs, account, market, side, replacement price,
  original remaining quantity, replacement fills and remainder, and
  whether the replacement retained its priority.
- `CommandRejected` (308) reports the command ID and business rejection
  for a committed rejection. Use the command ID to look up the outgoing
  place, cancel, amend, or market action. Session errors are UDP responses.

Private frames carry `stream_epoch`, contiguous `packet_sequence`,
`wal_sequence`, `event_index`, and `event_count`. Every event with the same WAL
sequence is one ACID engine transition. A projection buffers all
`event_count` indexes and applies them in one database transaction with the
completed WAL cursor. Discard any partial live record before replaying from
that cursor.

Live private events are emitted only after their source record is durable.
`visit_private_events` is the canonical record visitor used by both live
publication and `replay_private_events`, so recovery cannot reinterpret a
transition differently. UDP remains best effort: a packet-sequence gap causes
the consumer to stop applying live data and recover over a reliable channel.

`Engine::account_snapshot(account)` returns the account's open orders at one
committed WAL sequence. Use it to reconcile working orders and quantities.
Recover balance and position state from the venue ledger and replay
executions after the ledger's saved cursor. If that cursor has expired,
bridge the gap from a retained execution archive or a reconciled venue
checkpoint. The Go example shows ledger updates in the same transaction as
the replay cursor. [Go venue ledger recovery](../../venue_go_example/README.md#recover-the-venue-ledger)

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
