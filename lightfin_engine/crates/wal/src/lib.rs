//! Append-only, group-commit write-ahead log.
//!
//! The design goal is to decouple durability from the hot path: appending
//! never blocks on `fsync`. A background thread batches whatever arrived
//! since its last pass and issues one `fsync` per batch, so throughput is
//! bounded by disk bandwidth and batch size, not by per-entry `fsync`
//! latency. Callers that need "this can't be considered done until it's
//! durable" semantics simply await the [`DurabilityFuture`] returned
//! alongside the assigned sequence number before acking further up the
//! stack. What each batch boundary forces to storage is configurable
//! ([`SyncLevel`], Aeron Archive's `sync.level`): weaker levels trade
//! power-loss durability of the acknowledged tail for a boundary that no
//! longer costs an `fsync`.
//!
//! Every entry carries a consensus term alongside its index, and the log
//! supports the two operations a replicated-log role adds to an append-only
//! file: durable [`HardState`] (term/vote/commit) and suffix truncation
//! ([`Wal::truncate_from`]) for discarding an uncommitted tail a new
//! leader's log supersedes. A single-instance deployment leaves the term at
//! zero and never truncates; nothing else changes.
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
    HardState, WalSnapshot, claim_next_leader_term, copy_committed_checkpoint, latest_snapshot_seq,
    load_latest_snapshot, read_hard_state, replay, replay_after, replay_through,
    write_consensus_snapshot, write_hard_state, write_snapshot,
};
pub use segment::{EntryKind, WalEntry};
pub use writer::{
    DEFAULT_QUEUE_CAPACITY, DurabilityFuture, DurableWatermark, FSYNC_LATENCY_BUCKETS_MICROS,
    FsyncLatencySnapshot, RecyclableDurabilityFuture, SyncLevel, Wal, WalConfig, WalFaultInjector,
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
            sync: SyncLevel::Data,
        }
    }

    fn entry(index: u64, term: u64, payload: &[u8]) -> WalEntry {
        WalEntry {
            index,
            term,
            kind: EntryKind::Normal,
            payload: payload.to_vec(),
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
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!(entry.index, i as u64 + 1);
            assert_eq!(entry.term, 0, "single-instance appends carry term 0");
            assert_eq!(entry.kind, EntryKind::Normal);
            assert_eq!(entry.payload, format!("entry-{i}").as_bytes());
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

    /// Whatever the sync level forces at the batch boundary, the observable
    /// contract is identical: acknowledgements resolve in order, the durable
    /// watermark advances, segment rotation still works, and a clean close
    /// leaves every acknowledged entry replayable. (What a test cannot
    /// observe is the power-loss window - the process's own reads are served
    /// from the same page cache a weaker level leaves the tail in.)
    #[tokio::test]
    async fn every_sync_level_acknowledges_and_recovers_appends() {
        for sync in [
            SyncLevel::PageCache,
            SyncLevel::Barrier,
            SyncLevel::Data,
            SyncLevel::All,
        ] {
            let dir = tempdir().unwrap();
            let wal = Wal::open(WalConfig {
                sync,
                ..config(dir.path())
            })
            .unwrap();
            // Enough volume to cross the 4096-byte segment boundary, so the
            // always-forced rotation path runs under every level.
            for index in 0..200u64 {
                wal.append(index.to_le_bytes().to_vec()).unwrap();
            }
            let last = wal.append_durable(b"tail".to_vec()).await.unwrap();
            assert_eq!(wal.durable_sequence(), last, "{sync:?}");
            wal.close().unwrap();

            let entries = replay(dir.path()).unwrap();
            assert_eq!(entries.len(), 201, "{sync:?}");
            assert_eq!(entries.last().unwrap().payload, b"tail", "{sync:?}");
        }
    }

    #[tokio::test]
    async fn recyclable_append_returns_the_fsynced_payload_allocation() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        let mut payload = Vec::with_capacity(256);
        payload.extend_from_slice(b"pooled-entry");
        let original_ptr = payload.as_ptr();
        let original_capacity = payload.capacity();

        let (seq, durable) = wal
            .append_recyclable(wal.term(), EntryKind::Normal, payload)
            .unwrap();
        let returned = durable.await.unwrap();

        assert_eq!(seq, 1);
        assert_eq!(returned, b"pooled-entry");
        assert_eq!(returned.as_ptr(), original_ptr);
        assert_eq!(returned.capacity(), original_capacity);
        assert_eq!(replay(dir.path()).unwrap(), vec![entry(1, 0, &returned)]);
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn injected_disk_stall_blocks_durability_until_resumed() {
        let dir = tempdir().unwrap();
        let wal = std::sync::Arc::new(Wal::open(config(dir.path())).unwrap());
        let faults = wal.fault_injector();
        faults.stall();

        let (_, durable) = wal.append(b"blocked-fsync".to_vec()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), async {
                while wal.durable_sequence() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .is_err(),
            "a stalled device must not advance the durable watermark"
        );

        faults.resume();
        tokio::time::timeout(Duration::from_secs(1), durable)
            .await
            .expect("flush resumes promptly")
            .expect("resumed flush succeeds");
        assert_eq!(wal.durable_sequence(), 1);
    }

    #[tokio::test]
    async fn injected_disk_full_fails_waiters_and_the_watermark() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        let watermark = wal.watermark();
        wal.fault_injector().fail_no_space();

        let (_, durable) = wal.append(b"no-space".to_vec()).unwrap();
        assert!(durable.await.is_err());
        tokio::time::timeout(Duration::from_secs(1), async {
            while !watermark.failed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!watermark.reached(1));
        assert!(matches!(
            wal.append(b"later".to_vec()),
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
        assert_eq!(entries.last().unwrap().index, entry_count);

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
        assert_eq!(entries[5].index, 6);
        assert_eq!(entries[5].payload, b"second-0");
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
        assert_eq!(entries.last().unwrap().index, 200);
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
        assert_eq!(entries.last().unwrap(), &entry(3, 0, b"replacement"));
    }

    #[tokio::test]
    async fn snapshot_sequence_advances_a_fresh_wal() {
        let dir = tempdir().unwrap();
        write_snapshot(dir.path(), 41, 0, b"state-at-41").unwrap();

        let wal = Wal::open(config(dir.path())).unwrap();
        let seq = wal
            .append_durable(b"after-snapshot".to_vec())
            .await
            .unwrap();
        assert_eq!(seq, 42);
        wal.close().unwrap();
    }

    #[tokio::test]
    async fn checkpoint_copy_refuses_a_missing_commit_or_existing_destination() {
        let source = tempdir().unwrap();
        let vault = tempdir().unwrap();
        let archive = vault.path().join("archive");
        write_snapshot(source.path(), 41, 7, b"checkpoint").unwrap();
        let mut hard_state = HardState {
            term: 8,
            vote: 2,
            commit: 43,
        };
        write_hard_state(source.path(), hard_state).unwrap();
        let wal = Wal::open(config(source.path())).unwrap();
        assert_eq!(wal.append_durable(b"committed".to_vec()).await.unwrap(), 42);
        wal.close().unwrap();

        assert!(matches!(
            copy_committed_checkpoint(source.path(), &archive),
            Err(WalError::Corrupt { .. })
        ));
        assert!(!archive.exists());

        hard_state.commit = 42;
        write_hard_state(source.path(), hard_state).unwrap();
        assert_eq!(
            copy_committed_checkpoint(source.path(), &archive).unwrap(),
            (41, 42)
        );
        let archived_state = read_hard_state(&archive).unwrap();
        assert_eq!(
            archived_state,
            HardState {
                vote: 0,
                ..hard_state
            }
        );
        assert!(matches!(
            copy_committed_checkpoint(source.path(), &archive),
            Err(WalError::Io(error)) if error.kind() == std::io::ErrorKind::AlreadyExists
        ));
        assert_eq!(read_hard_state(&archive).unwrap(), archived_state);
        assert_eq!(replay(&archive).unwrap(), vec![entry(42, 8, b"committed")]);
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
        write_snapshot(dir.path(), snapshot_seq, wal.term(), b"state-at-40").unwrap();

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
            vec![entry(41, 0, b"after-checkpoint")]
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
    async fn install_snapshot_resets_the_log_and_resumes_after_the_boundary() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(WalConfig {
            // Small segments so the discarded prefix spans several files.
            segment_max_bytes: 128,
            ..config(dir.path())
        })
        .unwrap();
        for i in 1..=12u32 {
            wal.append_durable(format!("entry-{i:04}").into_bytes())
                .await
                .unwrap();
        }
        assert_eq!(wal.durable_sequence(), 12);

        // A snapshot from the leader fast-forwards this replica past its
        // entire local log to sequence 40.
        wal.install_snapshot(40, 7, b"membership", b"state-at-40")
            .await
            .unwrap();
        assert_eq!(
            wal.durable_sequence(),
            40,
            "the durable head jumps to the snapshot boundary"
        );
        assert_eq!(
            wal.term(),
            7,
            "the snapshot term is stamped onto the writer"
        );
        assert!(
            replay_after(dir.path(), Some(40)).unwrap().is_empty(),
            "the superseded prefix is gone"
        );
        let snapshot = load_latest_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(snapshot.index, 40);
        assert_eq!(snapshot.term, 7);
        assert_eq!(snapshot.membership, b"membership");
        assert_eq!(snapshot.payload, b"state-at-40");

        // The streamed suffix resumes exactly after the boundary.
        let seq = wal
            .append_durable(b"after-snapshot".to_vec())
            .await
            .unwrap();
        assert_eq!(seq, 41);
        assert_eq!(
            replay_after(dir.path(), Some(40)).unwrap(),
            vec![entry(41, 7, b"after-snapshot")]
        );
        wal.close().unwrap();

        // A reopen recovers the snapshot boundary and continues numbering.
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
    fn a_segment_with_a_foreign_magic_fails_closed() {
        let dir = tempdir().unwrap();
        // An old-format (or foreign) segment must not be misread entry by
        // entry; the header check reports it as corruption immediately.
        std::fs::write(
            crate::segment::list_segments(dir.path())
                .unwrap()
                .first()
                .map(|(_, p)| p.clone())
                .unwrap_or_else(|| dir.path().join(format!("{:020}.wal", 1))),
            b"OLDFORMATnot-a-valid-segment",
        )
        .unwrap();

        let error = replay(dir.path()).unwrap_err();
        assert!(
            matches!(error, WalError::Corrupt { .. }),
            "expected a magic mismatch, got {error:?}"
        );
        assert!(matches!(
            Wal::open(config(dir.path())),
            Err(WalError::Corrupt { .. })
        ));
    }

    #[tokio::test]
    async fn truncate_from_discards_the_suffix_and_reuses_its_indexes() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(WalConfig {
            // Small segments so the truncation spans segment files: later
            // ones are deleted whole, the containing one is cut mid-file.
            segment_max_bytes: 128,
            ..config(dir.path())
        })
        .unwrap();
        for i in 1..=20u32 {
            wal.append_durable(format!("entry-{i:04}").into_bytes())
                .await
                .unwrap();
        }
        assert_eq!(wal.durable_sequence(), 20);

        wal.truncate_from(8).await.unwrap();
        assert_eq!(
            wal.durable_sequence(),
            7,
            "the durable head regresses to the last surviving entry"
        );

        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), 7);
        assert_eq!(entries.last().unwrap().index, 7);

        // The freed indexes are reused by subsequent appends - this is the
        // conflict path, where a new leader's entries replace the suffix.
        let seq = wal.append_durable(b"replacement-8".to_vec()).await.unwrap();
        assert_eq!(seq, 8);
        wal.close().unwrap();

        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries.len(), 8);
        assert_eq!(entries.last().unwrap(), &entry(8, 0, b"replacement-8"));

        // A reopen sees the repaired, contiguous log.
        let reopened = Wal::open(config(dir.path())).unwrap();
        assert_eq!(reopened.durable_sequence(), 8);
        reopened.close().unwrap();
    }

    #[tokio::test]
    async fn truncating_at_or_above_the_head_is_a_no_op() {
        let dir = tempdir().unwrap();
        let wal = Wal::open(config(dir.path())).unwrap();
        wal.append_durable(b"one".to_vec()).await.unwrap();

        wal.truncate_from(2).await.unwrap();
        wal.truncate_from(999).await.unwrap();
        assert_eq!(wal.durable_sequence(), 1);
        assert_eq!(replay(dir.path()).unwrap().len(), 1);

        assert!(matches!(
            wal.truncate_from(0).await,
            Err(WalError::Corrupt { .. })
        ));
        wal.close().unwrap();
    }

    #[tokio::test]
    async fn appends_carry_the_current_term_and_recovery_restores_it() {
        let dir = tempdir().unwrap();
        {
            let wal = Wal::open(config(dir.path())).unwrap();
            assert_eq!(wal.term(), 0);
            wal.append_durable(b"term-zero".to_vec()).await.unwrap();

            // Consensus persists the new term durably before stamping it.
            write_hard_state(
                dir.path(),
                HardState {
                    term: 3,
                    vote: 0,
                    commit: 0,
                },
            )
            .unwrap();
            wal.set_term(3);
            wal.set_term(2); // A stale caller cannot lower the term.
            assert_eq!(wal.term(), 3);
            wal.append_durable(b"term-three".to_vec()).await.unwrap();
            wal.close().unwrap();
        }

        let entries = replay(dir.path()).unwrap();
        assert_eq!(entries[0].term, 0);
        assert_eq!(entries[1].term, 3);

        // A reopened writer resumes stamping the recovered hard-state term.
        let reopened = Wal::open(config(dir.path())).unwrap();
        assert_eq!(reopened.term(), 3);
        reopened
            .append_durable(b"after-reopen".to_vec())
            .await
            .unwrap();
        reopened.close().unwrap();
        assert_eq!(replay(dir.path()).unwrap()[2].term, 3);
    }

    #[test]
    fn corrupt_snapshot_fails_loudly_instead_of_loading_garbage() {
        let dir = tempdir().unwrap();
        write_snapshot(dir.path(), 5, 0, b"good-state").unwrap();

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
        write_snapshot(dir.path(), 10, 1, b"state-at-10").unwrap();
        write_snapshot(dir.path(), 20, 2, b"state-at-20").unwrap();

        let snapshot = load_latest_snapshot(dir.path()).unwrap().unwrap();
        assert_eq!(snapshot.index, 20);
        assert_eq!(snapshot.term, 2);
        assert_eq!(snapshot.payload, b"state-at-20");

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
    fn hard_state_round_trips_and_defaults_to_zero() {
        let dir = tempdir().unwrap();
        assert_eq!(read_hard_state(dir.path()).unwrap(), HardState::default());

        let state = HardState {
            term: 7,
            vote: 2,
            commit: 41,
        };
        write_hard_state(dir.path(), state).unwrap();
        assert_eq!(read_hard_state(dir.path()).unwrap(), state);
    }

    #[test]
    fn leader_term_claims_advance_monotonically_and_clear_the_vote() {
        let dir = tempdir().unwrap();
        write_hard_state(
            dir.path(),
            HardState {
                term: 4,
                vote: 3,
                commit: 17,
            },
        )
        .unwrap();

        assert_eq!(claim_next_leader_term(dir.path()).unwrap(), 5);
        assert_eq!(
            read_hard_state(dir.path()).unwrap(),
            HardState {
                term: 5,
                vote: 0,
                commit: 17,
            },
            "a claimed term keeps the commit hint and clears any granted vote"
        );
        assert_eq!(claim_next_leader_term(dir.path()).unwrap(), 6);
    }
}
