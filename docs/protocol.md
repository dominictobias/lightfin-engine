# Lightfin trusted gateway protocol

Lightfin receives already-authorized commands from a venue gateway. This is
not a public API: authentication, entitlement checks, rate limits, REST,
WebSocket, and FIX are the venue's responsibility.

## Client contract

- The venue assigns every gateway session a stable non-zero `client_id`.
- A client persists its next command sequence and never reuses a
  `(client_id, sequence)` for different command bytes.
- Sequences start at one and increase by exactly one.
- A complete message must fit in one datagram. Fragmentation is forbidden.
- A client may pipeline commands. Lightfin does not buffer or reorder a gap:
  commands after a gap receive `NotApplied { expected_sequence }` and the
  client retransmits from that sequence.
- A client retains every unacknowledged command until it receives a durable
  `Committed` response.
- A timeout is not evidence of failure. The client retransmits the identical
  command; Lightfin's durable command identity makes this idempotent.
- Health requests are unsequenced and do not participate in command ordering.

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
| 10 | 2 | Flags; must be zero in version 1 |
| 12 | 4 | Client id |
| 16 | 8 | Command sequence |

Unknown versions, kinds, flags, enum values, non-zero reserved fields, and
incorrect lengths fail closed. Version 1's largest message is below 128 bytes
and therefore well below a normal Ethernet MTU.

Order identifiers are `(client_id, order_sequence)`. Keeping the client id in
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
