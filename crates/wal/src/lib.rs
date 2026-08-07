//! Append-only, group-commit write-ahead log.
//!
//! The design goal is to decouple durability from the hot path: appending
//! never blocks on `fsync`. A background thread batches whatever arrived
//! since its last pass and issues one `fsync` per batch, so throughput is
//! bounded by disk bandwidth and batch size, not by per-entry `fsync`
//! latency. Callers that need "this can't be considered done until it's
//! durable" semantics simply await the [`DurabilityFuture`] returned
//! alongside the assigned sequence number before acking further up the
//! stack.
//!
//! Recovery ([`replay`], [`replay_after`]) and [`write_snapshot`] /
//! [`load_latest_snapshot`] let a caller rebuild in-memory state
//! deterministically after a crash: load the latest snapshot, then replay
//! every WAL entry after the snapshot's sequence number.
//!
//! [`Wal::checkpoint`] plus [`Wal::compact_through`] provide the safe
//! compaction path: stop state mutation, establish a durable segment
//! boundary, write the snapshot, then reclaim the closed segments it covers.

mod error;
mod recovery;
mod segment;
mod writer;

pub use error::WalError;
pub use recovery::{
    claim_next_leader_term, install_snapshot, load_latest_snapshot, read_leader_term, replay,
    replay_after, write_leader_term, write_snapshot,
};
pub use writer::{
    DEFAULT_QUEUE_CAPACITY, DurabilityFuture, DurableWatermark, FSYNC_LATENCY_BUCKETS_MICROS,
    FsyncLatencySnapshot, RecyclableDurabilityFuture, Wal, WalConfig,
};

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tempfile::tempdir;

    use super::*;

    fn config(dir: &std::path::Path) -> WalConfig {
        WalConfig {
            dir: dir.to_path_buf(),
            segment_max_bytes: 4096,
            flush_interval: Duration::from_millis(1),
            max_batch: 64,
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
        }
    }

    #[tokio::test]
    async fn append_and_replay_round_trip_in_order() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();

        let mut seqs = Vec::new();
        for i in 0..10u32 {
            let seq = wal
                .append_durable(format!("entry-{i}").into_bytes())
                .await
                .unwrap();
            seqs.push(seq);
        }
        assert_eq!(seqs, (1..=10).collect::<Vec<_>>());
        assert_eq!(wal.durable_sequence(), 10);

        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), 10);
        for (i, (seq, payload)) in entries.iter().enumerate() {
            assert_eq!(*seq, i as u64 + 1);
            assert_eq!(payload, format!("entry-{i}").as_bytes());
        }

        wal.close().unwrap();
    }

    #[tokio::test]
    async fn durable_sequence_includes_recovered_history_and_advances_only_after_fsync() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        wal.append_durable(b"one".to_vec()).await.unwrap();
        wal.append_durable(b"two".to_vec()).await.unwrap();
        assert_eq!(wal.durable_sequence(), 2);
        wal.close().unwrap();

        let wal = Wal::open(config(dir.path())).unwrap();
        assert_eq!(
            wal.durable_sequence(),
            2,
            "process-lifetime counters reset, but the recovered durable head must not"
        );
        let (seq, durable) = wal.append(b"three".to_vec()).unwrap();
        assert_eq!(seq, 3);
        durable.await.unwrap();
        assert_eq!(wal.durable_sequence(), 3);
    }

    #[tokio::test]
    async fn recyclable_append_returns_the_fsynced_payload_allocation() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        let mut payload = Vec::with_capacity(256);
        payload.extend_from_slice(b"pooled-entry");
        let original_ptr = payload.as_ptr();
        let original_capacity = payload.capacity();

        let (seq, durable) = wal.append_recyclable(payload).unwrap();
        let returned = durable.await.unwrap();

        assert_eq!(seq, 1);
        assert_eq!(returned, b"pooled-entry");
        assert_eq!(returned.as_ptr(), original_ptr);
        assert_eq!(returned.capacity(), original_capacity);
        assert_eq!(replay(dir.path()).unwrap(), vec![(1, returned.clone())]);
        wal.close().unwrap();
    }

    #[tokio::test]
    async fn group_commit_batches_concurrent_appends_into_few_fsyncs() {
        let dir = tempdir().unwrap();
        let wal = std::sync::Arc::new(
            Wal::open(WalConfig {
                flush_interval: Duration::from_millis(20),
                max_batch: 1024,
                ..config(dir.path())
            })
            .unwrap(),
        );

        let mut tasks = Vec::new();
        for i in 0..500u32 {
            let wal = wal.clone();
            tasks.push(tokio::spawn(async move {
                wal.append_durable(format!("entry-{i}").into_bytes())
                    .await
                    .unwrap();
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }

        assert_eq!(wal.entries_written(), 500);
        // 500 durable appends batched behind a 20ms window should cost far
        // fewer than 500 fsyncs - this is the whole point of group commit.
        assert!(
            wal.flush_count() < 50,
            "expected group commit to batch appends, got {} flushes for 500 entries",
            wal.flush_count()
        );
        let latency = wal.fsync_latency();
        assert_eq!(latency.count, wal.flush_count());
        assert_eq!(
            latency.bucket_counts.iter().sum::<u64>(),
            latency.count,
            "each completed fsync must land in exactly one latency bucket"
        );
        assert!(latency.sum_nanos > 0);
    }

    #[tokio::test]
    async fn unrecoverable_writer_failure_is_counted() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(WalConfig {
            // Force the second entry to rotate. Removing the WAL directory
            // after the first durable append then makes opening that segment
            // fail deterministically while the current file remains valid.
            segment_max_bytes: 1,
            ..config(dir.path())
        })
        .unwrap();

        wal.append_durable(b"first".to_vec()).await.unwrap();
        let watermark = wal.watermark();
        assert!(watermark.reached(1));
        assert!(!watermark.reached(2));
        assert!(!watermark.failed());
        std::fs::remove_dir_all(dir.path()).unwrap();

        let (_, durable) = wal.append(b"second".to_vec()).unwrap();
        assert!(durable.await.is_err());
        tokio::time::timeout(Duration::from_secs(1), async {
            while wal.write_failures() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(wal.write_failures(), 1);
        assert!(watermark.failed());
        assert!(!watermark.reached(2));
        assert!(matches!(
            wal.append(b"after-failure".to_vec()),
            Err(WalError::Closed)
        ));
    }

    #[test]
    fn dropping_wal_drains_queued_appends_before_relinquishing_directory() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(WalConfig {
            // One fsync per entry keeps a meaningful queue behind the caller,
            // making this exercise shutdown rather than normal fast-path
            // flushing.
            max_batch: 1,
            ..config(dir.path())
        })
        .unwrap();

        let entry_count = 128u64;
        let mut durability = Vec::with_capacity(entry_count as usize);
        for i in 1..=entry_count {
            let (seq, durable) = wal.append(format!("queued-{i}").into_bytes()).unwrap();
            assert_eq!(seq, i);
            durability.push(durable);
        }

        drop(wal);

        assert!(
            durability
                .iter_mut()
                .all(|durable| durable.try_recv().is_ok()),
            "drop returned before every queued append became durable"
        );
        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), entry_count as usize);
        assert_eq!(entries.last().unwrap().0, entry_count);

        // Reopening immediately after Drop must see the completed writer and
        // continue from its final sequence, never race its file handle.
        let reopened = Wal::open(config(dir.path())).unwrap();
        let (seq, mut durable) = reopened.append(b"after-drop".to_vec()).unwrap();
        assert_eq!(seq, entry_count + 1);
        drop(reopened);
        assert!(durable.try_recv().is_ok());
    }

    /// A stalled `fsync` (or just a burst faster than the flusher can drain)
    /// must reject once `queue_capacity` is reached instead of growing the
    /// backlog without bound, and a rejection must never consume a sequence
    /// number - the next append to actually get in still lands at exactly
    /// `last_ok_seq + 1`, preserving the gap-free numbering recovery relies
    /// on.
    #[test]
    fn append_rejects_without_a_sequence_gap_once_the_queue_is_full() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(WalConfig {
            // One real fsync per entry keeps the flusher slower than the
            // producer's tight in-memory loop below, same as the drain test
            // above, so the bounded queue actually fills up.
            max_batch: 1,
            queue_capacity: 4,
            ..config(dir.path())
        })
        .unwrap();

        let mut last_ok_seq = 0;
        let mut rejected = false;
        for _ in 0..10_000 {
            match wal.append(b"burst".to_vec()) {
                Ok((seq, _durable)) => last_ok_seq = seq,
                Err(WalError::QueueFull { capacity }) => {
                    assert_eq!(capacity, 4);
                    rejected = true;
                    break;
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        assert!(
            rejected,
            "expected the bounded queue to reject at least one append under a tight-loop burst"
        );
        assert!(wal.queue_rejections() >= 1);

        let (seq, _durable) = loop {
            match wal.append(b"after-reject".to_vec()) {
                Ok(ok) => break ok,
                Err(WalError::QueueFull { .. }) => continue,
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        };
        assert_eq!(
            seq,
            last_ok_seq + 1,
            "a rejected append must not have consumed a sequence number"
        );

        wal.close().unwrap();
    }

    #[tokio::test]
    async fn reopen_resumes_sequence_numbers_and_preserves_prior_entries() {
        let dir = tempdir().unwrap();
        {
            let wal = Wal::open(config(dir.path())).unwrap();
            for i in 0..5u32 {
                wal.append_durable(format!("first-{i}").into_bytes())
                    .await
                    .unwrap();
            }
            wal.close().unwrap();
        }
        {
            let wal = Wal::open(config(dir.path())).unwrap();
            let (seq, durable) = wal.append(Vec::from("second-0")).unwrap();
            durable.await.unwrap();
            assert_eq!(seq, 6);
            wal.close().unwrap();
        }

        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), 6);
        assert_eq!(entries[5].0, 6);
        assert_eq!(entries[5].1, b"second-0");
    }

    #[tokio::test]
    async fn rotates_segments_once_size_threshold_is_exceeded() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        for i in 0..200u32 {
            wal.append_durable(format!("padded-entry-{i:04}").into_bytes())
                .await
                .unwrap();
        }
        wal.close().unwrap();

        let segments = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .and_then(|e| e.to_str())
                    == Some("wal")
            })
            .count();
        assert!(
            segments > 1,
            "expected segment rotation, got {segments} segment file(s)"
        );

        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), 200);
        assert_eq!(entries.last().unwrap().0, 200);
    }

    #[tokio::test]
    async fn replay_stops_cleanly_at_a_truncated_tail_entry() {
        let dir = tempdir().unwrap();
        {
            let wal = Wal::open(config(dir.path())).unwrap();
            for i in 0..3u32 {
                wal.append_durable(format!("entry-{i}").into_bytes())
                    .await
                    .unwrap();
            }
            wal.close().unwrap();
        }

        // Simulate a crash mid-write: chop the last few bytes off the
        // single segment file so the final entry is incomplete.
        let (_, path) = crate::segment::list_segments(dir.path())
            .unwrap()
            .pop()
            .unwrap();
        let full_len = std::fs::metadata(&path).unwrap().len();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(full_len - 3).unwrap();

        let entries = replay(dir.path()).unwrap();
        assert_eq!(
            entries.len(),
            2,
            "truncated tail entry should be dropped, not error"
        );

        // Reopening repairs the partial bytes before accepting the next
        // append, so the replacement sequence remains visible to replay.
        let wal = Wal::open(config(dir.path())).unwrap();
        let seq = wal.append_durable(b"replacement".to_vec()).await.unwrap();
        assert_eq!(seq, 3);
        wal.close().unwrap();
        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries.last().unwrap(), &(3, b"replacement".to_vec()));
    }

    #[tokio::test]
    async fn snapshot_sequence_advances_a_fresh_wal() {
        let dir = tempdir().unwrap();
        write_snapshot(dir.path(), 41, b"state-at-41").unwrap();

        let wal = Wal::open(config(dir.path())).unwrap();
        let seq = wal
            .append_durable(b"after-snapshot".to_vec())
            .await
            .unwrap();
        assert_eq!(seq, 42);
        wal.close().unwrap();
    }

    #[tokio::test]
    async fn checkpoint_flushes_rotates_and_compacts_snapshotted_segments() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        let mut durability = Vec::new();
        for i in 0..40u32 {
            let (_, durable) = wal.append(format!("entry-{i:04}").into_bytes()).unwrap();
            durability.push(durable);
        }

        let snapshot_seq = wal.checkpoint().await.unwrap();
        assert_eq!(snapshot_seq, 40);
        for durable in durability {
            durable.await.unwrap();
        }
        write_snapshot(dir.path(), snapshot_seq, b"state-at-40").unwrap();

        let removed = wal.compact_through(snapshot_seq).unwrap();
        assert!(removed > 0, "checkpointed segments should be reclaimed");
        assert!(
            replay_after(dir.path(), Some(snapshot_seq))
                .unwrap()
                .is_empty()
        );

        let seq = wal
            .append_durable(b"after-checkpoint".to_vec())
            .await
            .unwrap();
        assert_eq!(seq, 41);
        assert_eq!(
            replay_after(dir.path(), Some(snapshot_seq)).unwrap(),
            vec![(41, b"after-checkpoint".to_vec())]
        );
        wal.close().unwrap();

        let reopened = Wal::open(config(dir.path())).unwrap();
        assert_eq!(
            reopened
                .append_durable(b"after-reopen".to_vec())
                .await
                .unwrap(),
            42
        );
        reopened.close().unwrap();
    }

    #[tokio::test]
    async fn reopen_repairs_a_partial_length_prefix() {
        use std::io::Write;

        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        wal.append_durable(b"complete".to_vec()).await.unwrap();
        wal.close().unwrap();

        let (_, path) = crate::segment::list_segments(dir.path())
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        let valid_len = std::fs::metadata(&path).unwrap().len();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&[1, 2])
            .unwrap();

        Wal::open(config(dir.path())).unwrap().close().unwrap();
        assert_eq!(std::fs::metadata(path).unwrap().len(), valid_len);
    }

    #[test]
    fn corrupt_snapshot_fails_loudly_instead_of_loading_garbage() {
        let dir = tempdir().unwrap();
        write_snapshot(dir.path(), 5, b"good-state").unwrap();

        let path = dir.path().join(format!("snapshot-{:020}.bin", 5));
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, bytes).unwrap();

        let error = load_latest_snapshot(dir.path()).unwrap_err();
        assert!(
            matches!(error, WalError::Corrupt { .. }),
            "expected checksum mismatch, got {error:?}"
        );
    }

    #[test]
    fn snapshot_round_trips_and_keeps_only_the_latest() {
        let dir = tempdir().unwrap();
        write_snapshot(dir.path(), 10, b"state-at-10").unwrap();
        write_snapshot(dir.path(), 20, b"state-at-20").unwrap();

        let (seq, bytes) = load_latest_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(seq, 20);
        assert_eq!(bytes, b"state-at-20");

        let snapshot_files = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_str()
                    .unwrap()
                    .starts_with("snapshot-")
            })
            .count();
        assert_eq!(snapshot_files, 1, "older snapshots should be pruned");
    }

    #[test]
    fn leader_term_starts_at_zero_and_claims_advance_monotonically() {
        let dir = tempdir().unwrap();
        assert_eq!(read_leader_term(dir.path()).unwrap(), 0);

        assert_eq!(claim_next_leader_term(dir.path()).unwrap(), 1);
        assert_eq!(claim_next_leader_term(dir.path()).unwrap(), 2);
        assert_eq!(read_leader_term(dir.path()).unwrap(), 2);
    }

    #[test]
    fn write_leader_term_is_durable_across_a_fresh_read() {
        // write_leader_term itself is a plain setter with no monotonicity
        // check - that's enforced by callers (claim_next_leader_term's
        // read-then-write, and replication's stale-rejection check), not
        // by this primitive.
        let dir = tempdir().unwrap();
        write_leader_term(dir.path(), 7).unwrap();
        assert_eq!(read_leader_term(dir.path()).unwrap(), 7);
    }
}
