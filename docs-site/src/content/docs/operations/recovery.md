---
title: Recover and replay
description: Recover from a restart, feed gap, voter failure, or a full cluster loss.
---

Use the latest valid checkpoint and authoritative write-ahead log (WAL) to recover engine state. Use your saved WAL cursor to recover venue projections. Each recovers the records it owns.

| What happened | Where to start |
| --- | --- |
| Standalone process restart | Restart with the same configuration and WAL directory. Lightfin restores its checkpoint and applies subsequent records. |
| Leader failure with a surviving quorum | Let Raft elect a leader. Retry commands with their original identities and recover each feed projection from its cursor. |
| Feed gap or epoch change | Pause applying live events and use reliable replay or a snapshot and replay, depending on the projection. |
| Voter lost its storage | Follow the learner replacement runbook and wait for catch-up and committed membership change. |
| Whole cluster lost | Restore a verified checkpoint and committed WAL from the recovery vault. Reconcile command receipts, exposures, executions, and venue cursors before reopening trading. |

## Preserve a replay point

The public book can start from an L3 snapshot at a known committed WAL sequence, then replay newer records. Private account reconciliation needs complete effects. An open-order snapshot cannot reconstruct intervening fills, so retain executions or keep a reconciled venue checkpoint that covers them.

Take a recovery drill through your venue's ledger and command store as well as the engine. Acknowledgements, open orders, and venue balances each answer different questions after a restore.

## Runbooks

- [Replicated voter replacement](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#replace-a-voter-with-lost-storage)
- [Cluster loss, archive verification, and restore](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/cluster-recovery.md)
- [Admin dashboard setup](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md)
