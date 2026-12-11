---
title: Gateway protocol
description: Lightfin's transport, message framing, command identity, and feed recovery contract.
---

Lightfin's trusted gateway protocol uses FIX Simple Binary Encoding (SBE) over UDP. The [SBE schema](../../reference-schema.xml) defines the application messages and supports generating bindings for your language. The [protocol specification](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/protocol.md) covers template details, limits, and stream recovery.

## Send commands in sequence

1. Configure a nonzero numeric gateway `venue_id`, its allowed source IPs, and its grants on each voter. `trading` allows place, cancel, and amend. `market_administration` allows market listing and status changes.
2. Assign sequences starting at one for each gateway ID. Persist the original bytes before sending. Advance one sequence per command and keep every unanswered request available for retry.
3. A `Committed` reply carries the WAL sequence and the business outcome. A business rejection is itself a committed outcome. A sequence gap response gives the next expected sequence so the gateway can resend in order. A follower can return `NotLeader` with a leader hint.
4. Retry a timed-out command with the original sequence and bytes. If the engine returns `OutcomeExpired`, look up the command in the venue's outcome and execution history and reconcile it before releasing any reservation or sending a replacement.

The top-level string `venue_id` in the TOML identifies the durable engine history. The numeric gateway ID identifies a command stream within that history. Health requests are unsequenced.

## Decode a datagram

All fields are little-endian. A UDP datagram can pack several complete frames up to **1,400 bytes**. Advance by the declared length of each frame and validate frame boundaries, schema and version, template, exact block length, and field values before processing. A frame cannot span datagrams.

| Offset | Bytes | Field |
| ---: | ---: | --- |
| 0 | 4 | Total length, including this prefix |
| 4 | 2 | SBE fixed block length |
| 6 | 2 | Template ID |
| 8 | 2 | Schema ID (`77`) |
| 10 | 2 | Schema version (`3`) |
| 12 | Block length | Message body |

Prices and quantities are unsigned integers scaled by `100,000,000`. See the [schema](../../reference-schema.xml) for message bodies, and the [framing specification](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/protocol.md#framing) for packing and validation rules.

## Track feed continuity

Public and private feed frames carry a stream epoch, packet sequence, and WAL sequence. Use packet sequences to detect gaps within an epoch and WAL coordinates to persist progress. On a gap or an epoch change, recover from the last fully applied record before rejoining live UDP. Private frames include `event_index` and `event_count` so the consumer can apply a complete record atomically.

[Public snapshots and replay](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/protocol.md#public-market-data-exhaust) · [Private account state plane](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/protocol.md#private-account-state-plane)
