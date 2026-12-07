# Cluster-loss recovery

`lightfin-recovery` copies a committed Raft checkpoint and its WAL suffix to
a fresh directory. It preserves entry indexes, terms, and Raft membership,
and seeds the copy with the archived commit index and a cleared vote. Use the
matching engine build and venue and market configuration when recovering an
archive.

Operators can also launch a configured recovery job through the dashboard
or its API and review the reconciliation before approving ingress. See the
[operator recovery controls](admin-dashboard.md#run-recovery-jobs).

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

### Schedule off-cluster retention

Install the matching engine and recovery binaries under an immutable release
ID on the vault. On a systemd operations host, mount the off-cluster vault at
`/mnt/lightfin-vault` and give the `lightfin-retention` service account access
to it and to the deployment's capture mechanism. The timer runs every
15 minutes by default. Use a systemd drop-in to set a cadence that accounts
for capture duration and how far the voter's persisted commit hint can lag
the venue's independent records.

Prepare the deployment's executable capture adapter. It receives the vault
path as its only argument. It should acquire a stable voter image and identify
the matching venue config, release, and voter IDs at the archive's recovery
point, including any active replacement flags. Keep the image stable for the
full command, then release it. The adapter should return failure if any part
of retention fails. Once the adapter has prepared those inputs, run:

```sh
"$recovery" retain --source "$image" --vault "$1" --config "$venue_config" \
  --topology "$voter_record" --release-id "$release_id"
```

The command publishes an `archive-*` directory and logs its path. Pass that
directory to `copy` or `report` with `--source`. Each archive contains `wal/`,
the retained `venue.toml` and `voters.txt`, and `manifest.json` with the
checkpoint index, recovery index, and release ID. `copy` and `report` verify
the manifest's checkpoint and recovery indexes against the archived WAL.
Vault readers should use only published `archive-*` directories. Retain
matching releases as long as any archive references them. Apply age and
capacity policies on the vault to published archives.

From `lightfin_engine/` on the operations host, install the adapter and timer.
The installer runs one capture successfully before enabling the schedule.

```sh
sudo ./deploy/install-systemd.sh retention ./lightfin-capture
```

Put `--stage-only` before `retention` if you need to grant the service account
access or set a timer override first. Repeat the command without the flag to
run the first capture and enable the schedule. Check the journal for
`lightfin-retention.service` and the published manifest, then track the newest
successful archive and its recovery index against independent venue records.

## Restore and reconcile

Keep venue ingress and live feed consumers disconnected. Fence the old voters
and use a separate Raft network and fresh data directories for the replacement
cluster. Use the same verified archive for each voter and configure the Raft
IDs from the membership at the archive's recovery index. Record the voter IDs
alongside each retained archive, including any replacement in progress. For
an archive captured during replacement, start the two surviving voters and
the joining node from identical copies, using the original replacement flags
and isolated endpoints. Complete the replacement before reopening ingress.

```sh
# Set archive to the published path logged by retain.
archive='/mnt/lightfin-vault/archive-<capture-id>'
# On each isolated voter, use a fresh path on that voter's own disk.
"$recovery" copy --source "$archive" --output /srv/lightfin/restored
"$recovery" report --source /srv/lightfin/restored --config "$archive/venue.toml" > restored.tsv
diff -u expected.tsv restored.tsv
```

Make `expected.tsv` from the venue's independent committed bookkeeping at the
archive's recovery index. Report replays the seed in a temporary directory and
writes tab-separated records in the following order. Prices and quantities are
integers in units of 1e-8. A missing gateway watermark signifies zero.

| Row | Columns after the row type | Sort order |
| --- | --- | --- |
| `wal_sequence` | Applied WAL sequence | One row |
| `order` | Order ID, account ID, market ID, side, price, remaining quantity, priority WAL sequence | Market ID, priority sequence, order ID |
| `gateway` | Gateway venue ID, highest applied command sequence | Venue ID |

Resolve any mismatch or known committed command beyond the recovery index
before allowing new commands. Preserve original command identities and
receipts for reconciliation. Start the three identically seeded voters with
the [normal replicated-mode configuration](replication.md) and fresh feed
epochs. Verify a healthy leader and a committed term barrier beyond the
archived index. Reconcile gateway sequencers and projection cursors against
the verified history, then reopen ingress and resume feed consumers with
operator approval.

### Measure the deployed drill

Record the simulated loss time, the selected archive's recovery index, and
the venue's independently recorded last committed index at loss. Record the
age of the archived recovery point using the venue's timestamps, and count
committed commands after the recovery point from the venue records. Raft
indexes also count internal entries, so the index gap alone does not give
the command count. Measure elapsed time from simulated loss to the verified
replacement cluster and through the authorized reopening of ingress. Save
these measurements and the venue reconciliation alongside the drill record.

## Run the local drill

```sh
cargo test --release -p lightfin-server --test recovery
cargo test --release -p lightfin-consensus --test cluster \
  restore_drill_reconciles_an_isolated_cluster_after_total_loss
```

The CLI test copies and reports a published retention archive after removing
the original voter directory. It checks that the remaining order quantity and
gateway watermark reflect the committed fill and exclude the uncommitted
suffix.

The cluster drill commits a resting order, checkpoints it, and commits a
partial fill in the suffix. A partition leaves an additional command durable
on the old leader alone. The test archives the committed prefix, deletes the
original voters' temporary directories, starts three fresh voters, and
compares all reconciliation rows on each voter. It also verifies the original
fill receipt on retry and the first new command at the recovered gateway
sequence.
