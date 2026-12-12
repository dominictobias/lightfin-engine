---
title: Recover and replay
description: Recover from a restart, feed gap, voter failure, or a full cluster loss.
---

Use the latest valid checkpoint and authoritative write-ahead log (WAL) to recover engine state. Use your saved WAL cursor to recover venue projections. Each recovers the records it owns.

| What happened | Where to start |
| --- | --- |
| Standalone process restart | On a systemd deployment, run `sudo systemctl start lightfin.service` with the existing configuration and WAL directory. Lightfin restores its checkpoint and applies subsequent records. |
| Leader failure with a surviving quorum | Let Raft elect a leader. Retry commands with their original identities and recover each feed projection from its cursor. |
| Acknowledged commands missing after an OS crash or power loss | [Pause trading and reconcile the recovered history](#recover-after-losing-acknowledged-commands). |
| Feed gap or epoch change | [Recover from the last verified replay point](#preserve-a-replay-point). |
| Voter lost its storage | Follow the [learner replacement runbook](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#replace-a-voter-with-lost-storage) and wait for catch-up and committed membership change. |
| Whole cluster lost | [Restore from a verified archive](#restore-a-cluster-from-the-vault), then finish venue reconciliation before reopening trading. |

## Recover after losing acknowledged commands

With `page-cache` sync, a crashed voter can catch up if the healthy leader still has the acknowledged records. Use this procedure when the recovered engine history is missing acknowledged commands.

### Use Lightfin Admin on a surviving cluster

The dashboard uses a recovery plan configured with the venue's adapter for its gateway, feed consumers, and ledger. The screenshots use the example plan `venue-a-reconcile`. [Configure a plan and use the same workflow through the operator API](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#pause-and-reconcile-a-surviving-cluster)

1. **Start recovery.** On the dashboard home page, scroll to **Recovery**. In **Recovery plan**, choose the plan marked **Pause and reconcile**, then select **Pause and reconcile**. After any launch approvals, the worker asks the venue adapter to close customer ingress and suspend affected feed application and settlement. Once the adapter confirms the pause, the worker captures the surviving cluster. If trading must stop while the job is queued, close the venue gate directly.

   ![Recovery panel with the venue-a-reconcile plan selected and the Pause and reconcile button enabled](../../../assets/recovery/pause-and-reconcile.webp)

2. **Review the comparison.** Check **Recovery point**, **Open orders**, and **Gateway watermarks**. Select **Download venue report** and **Download engine report** to inspect the initial differences. In the example, both reports cover WAL 842, but two open orders differ. If the job shows **Reconciliation needs review**, [work through the reconciliation queue](#work-through-the-reconciliation-queue) before approving reopening. If it shows **Reconciliation mismatch**, keep the gate closed, [reconcile the venue records](#reconcile-the-venue-and-reopen-trading), and launch the plan again.

   ![Recovery job marked Reconciliation mismatch with two changed open orders and download links for the venue and engine reports](../../../assets/recovery/reconciliation-mismatch.webp)

3. **Approve reopening.** After the comparison matches or the venue verifies the reconciled records, check receipts, executions, and feed cursors. If the job shows **Awaiting ingress approval**, an eligible approver selects **Approve reopening ingress for** the plan. The adapter verifies the venue state again before opening the gate. Wait for the job to show **Complete**.

   ![Approver's view of a matching recovery job with the Approve reopening ingress for venue-a-reconcile button](../../../assets/recovery/approve-reopening.webp)

#### Work through the reconciliation queue

The queue appears on the recovery job when the venue enables command review. Keep the venue gate closed through verification and ingress approval. [Configure operator command reconciliation](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#enable-operator-command-reconciliation)

1. In **Reconcile venue records**, compare each venue record with the recovered engine record. This example shows a missing order on gateway 2. Its sequence, 4, matches the next expected sequence, so **Resubmit** is available.

   ![Recovery job showing a missing order on gateway 2 at sequence 4 and its Resubmit button](../../../assets/recovery/reconciliation-queue.webp)

2. Select **Resubmit**, review the gateway and sequence, then select **Confirm resubmission** to send the original saved command. Replaying a command can produce a different fill.

   ![Confirmation for resubmitting gateway 2, sequence 4, with Confirm resubmission and Cancel buttons](../../../assets/recovery/confirm-resubmission.webp)

3. Review the receipt and the refreshed comparison. If differences remain, resolve sequence gaps or discrepancies in fills or settlement through the venue's recovery process, then select **Recheck venue records**. In the example, the venue verified the recovered records and the job is **Awaiting ingress approval**.

   ![Recovery job awaiting ingress approval after the venue verifies the recovered records and order 2:4 is accepted at WAL 843](../../../assets/recovery/resubmission-receipt.webp)

### Pause order entry and feed application

Put the venue's REST, WebSocket, and FIX order entry into maintenance mode and stop gateway workers from submitting queued commands. Pause application of both live feeds and hold settlement for affected executions. Preserve the command store, receipts, and last fully applied feed cursors so you can compare them with the recovered history. The venue implements the exchange-wide ingress switch.

With a healthy quorum and market administration configured, you can also pause each affected market in Lightfin Admin. Open the dashboard home page, go to **Markets**, and select **Pause** on the market's row. Complete any configured approvals and wait for the market to show **paused**. This blocks new orders and amendments in that market. Cancels can still run, so keep the venue ingress switch closed to freeze all customer commands. [Market administration setup and API](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#manage-markets)

For a deployment using proxy authentication, the same request for market `42` is shown below. Use your admin origin and proxy credentials, and reuse the same idempotency key when retrying the request.

```sh
curl --fail-with-body https://ops.example.com/api/markets/actions \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: incident-842-pause-42' \
  --data '{"action":"pause","market_id":42}'
```

### Compare the engine and venue records

For a surviving Raft cluster, first confirm a serving leader in Lightfin Admin. Capture a stable point-in-time image of an up-to-date voter after recovery. For a vault restore, use the verified archive directory and its `venue.toml`. Run the matching `lightfin-recovery` binary on the operations host. The example uses an immutable voter image and the matching venue configuration. [Capture and archive requirements](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/cluster-recovery.md#retain-a-recoverable-point)

```sh
lightfin-recovery report --source /mnt/capture/recovered-voter \
  --config /srv/lightfin-recovery/venue.toml > actual.tsv
head -n 1 actual.tsv
```

Use the printed `wal_sequence` to export `expected.tsv` from the venue's independent records at that same point. The persisted commit index in the image can lag the leader. Match the engine's TSV format and ordering, with `wal_sequence`, `order`, and `gateway` rows. The order rows include remaining quantity and priority. The gateway rows give the highest applied command sequence for each gateway ID. Omit gateways with sequence zero. If the venue cannot verify that point in the recovered history, find an earlier common checkpoint and reconcile forward from there. A matching index alone cannot establish that the records match. [TSV fields and ordering](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/cluster-recovery.md#restore-and-reconcile)

```sh
diff -u expected.tsv actual.tsv
```

An empty diff means the reported WAL point, open orders, and gateway sequences agree. Separately compare the venue's receipts, executions, and cursors with the recovered history, including any acknowledgements after the report's WAL point. Keep ingress closed while any difference remains unexplained.

### Reconcile the venue and reopen trading

1. Compare saved receipts and exact command bytes with the recovered history. For each gateway, start with the engine's next expected sequence. Decide which commands to resubmit and send them through a controlled recovery path while public ingress stays closed. Use the original sequences and bytes. If the venue decides to leave a command out, resolve the resulting sequence gap before sending later commands on that gateway. If replay needs order entry in a paused market, select **Markets → Resume** while keeping the venue gate closed. Compare the resulting receipts and fills with what customers already saw. The SDK's automatic outbox recovery only resends pending operations.
2. Rebuild the public book and private projections from a verified common point. Reconcile open orders, fills, reservations, balances, positions, and any settlement already recorded. Replaying a missing order can produce a different fill. Resolve any previously published or settled execution through the venue's correction process. Set feed cursors to the last fully reconciled records in the recovered history.
3. Before reopening, verify a healthy leader, aligned gateway sequences and feed cursors, and agreement between the recovered engine and venue records. Resume paused markets in **Markets**, resume feed application from the reconciled cursors, then reopen customer order entry. For a dashboard-managed restore, use its ingress approval step once these checks pass.

## Restore a cluster from the vault

Keep venue ingress closed and fence the old voters from the replacement cluster. On the dashboard home page, under **Recovery → Recovery plan**, select the configured **Restore cluster** plan for the verified archive and click **Launch recovery**. If the job shows **Awaiting launch approval**, have the configured approvers select **Approve launch for** that plan.

Review **Recovery point**, **Open orders**, and **Gateway watermarks** on the job. If it shows **Reconciliation mismatch**, compare `expected.tsv` and `actual.tsv` in the job workspace with `diff -u` and resolve the discrepancy before proceeding. When the job shows **Awaiting ingress approval**, complete the venue checks above, then have the configured approvers select **Approve reopening ingress for** that plan. With zero ingress approvals configured, the plan's venue adapter performs those checks before opening ingress. Verify the job reaches **Complete**. [Recovery plans, adapter setup, and API commands](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md#run-recovery-jobs)

To restore offline, use the same verified archive to seed a fresh directory on each isolated voter. Run this command on each replacement host using the matching binary and a destination that does not exist yet. Then use the report and comparison steps above and verify the replacement quorum before restoring venue traffic. [Offline cluster restore procedure](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/cluster-recovery.md#restore-and-reconcile)

```sh
lightfin-recovery copy --source /mnt/lightfin-vault/archive-20261212 \
  --output /srv/lightfin/restored
```

## Preserve a replay point

On a feed gap or epoch change, stop applying live packets, discard any buffered partial record, and recover over your venue's reliable replay connection from the last fully applied WAL sequence. Apply complete records and save the cursor in the same venue transaction. Rejoin live delivery after catching up to the recovered cursor. [Feed replay procedure](../../concepts/venue-integration/#replay-account-effects-in-order)

If the cursor has expired, rebuild the public book from an L3 snapshot at a known committed WAL sequence, then replay newer records. For private account recovery, use a reconciled venue checkpoint and retained executions to cover the missing interval. An open-order snapshot cannot reconstruct intervening fills.

Take a recovery drill through your venue's ledger and command store as well as the engine. Acknowledgements, open orders, and venue balances each answer different questions after a restore.

## Runbooks

- [Replicated voter replacement](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#replace-a-voter-with-lost-storage)
- [Cluster loss, archive verification, and restore](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/cluster-recovery.md)
- [Admin dashboard setup](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md)
