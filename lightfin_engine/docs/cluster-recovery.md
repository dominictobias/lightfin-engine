# Cluster-loss recovery

`lightfin-recovery` copies a committed Raft checkpoint and its WAL suffix to
a fresh directory. It preserves entry indexes and terms and seeds the copy
with the archived commit index and a cleared vote. Use the matching engine
build and venue and market configuration when recovering an archive.

## Retain a recoverable point

On operations infrastructure, build the offline tool from `lightfin_engine/`.

```sh
cargo build --release -p lightfin-server --bin lightfin-recovery
recovery="$PWD/target/release/lightfin-recovery"
```

Give the tool an immutable, point-in-time image of one voter's WAL directory
with a published checkpoint, or copy from a gracefully stopped voter. A live
directory walk can race with checkpoint compaction or log truncation. Keep the
archive, matching venue configuration and engine build in a separate failure
domain from all voters. Restrict access since the archive includes account
and order state.

```sh
"$recovery" copy --source /mnt/capture/voter --output /mnt/vault/backup-001
```

Record the printed checkpoint and recovery index. The recovery index is the
higher of the checkpoint index and the persisted Raft commit hint. The hint
can lag a voter's live commit index, so retain the exact printed value with
the archive. Use venue receipts and a projection at a matching WAL cursor
to track the gap between the archive and the latest known committed commands.
A missing or invalid entry within the committed suffix aborts the copy.

## Restore and reconcile

Keep venue ingress and live feed consumers disconnected. Fence the old voters
and use a separate Raft network and fresh data directories for the replacement
cluster. Use the same verified archive for each of the three voters.

```sh
# On each isolated voter, use a fresh path on that voter's own disk.
"$recovery" copy --source /mnt/vault/backup-001 --output /srv/lightfin/restored
"$recovery" report --source /srv/lightfin/restored --config venue.toml > restored.tsv
diff -u expected.tsv restored.tsv
```

Make `expected.tsv` from the venue's independent committed bookkeeping at the
archive's recovery index. Report replays the seed in a temporary directory and
writes tab-separated records in the following order. Amounts are integers in
units of 1e-8. Missing balance rows and gateway watermarks signify zero.

| Row | Columns after the row type | Sort order |
| --- | --- | --- |
| `wal_sequence` | Applied WAL sequence | One row |
| `balance` | Account ID, asset ID, available amount, reserved amount | Account ID, asset ID |
| `hold` | Reservation ID, account ID, asset ID, remaining amount | Reservation ID |
| `gateway` | Gateway venue ID, highest applied command sequence | Venue ID |

Resolve any mismatch or known committed command beyond the recovery index
before allowing new commands. Preserve original command identities and
receipts for reconciliation. Start the three identically seeded voters with
the [normal replicated-mode configuration](replication.md) and fresh feed
epochs. Verify a healthy leader and a committed term barrier beyond the
archived index. Reconcile gateway sequencers and projection cursors against
the verified history, then reopen ingress and resume feed consumers with
operator approval.

## Run the local drill

```sh
cargo test --release -p lightfin-consensus --test cluster \
  restore_drill_reconciles_an_isolated_cluster_after_total_loss
```

The drill commits a funded resting order, checkpoints it, and commits a
partial fill in the suffix. A partition leaves an additional command durable
on the old leader alone. The test archives the committed prefix, deletes the
original voters' temporary directories, starts three fresh voters, and
compares all reconciliation rows on each voter. It also verifies the original
fill receipt on retry and the first new command at the recovered gateway
sequence.
