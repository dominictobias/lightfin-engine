//! Proves the reason this crate exists: batching many appends behind one
//! `fsync` (group commit) sustains far higher throughput than issuing an
//! `fsync` per entry, for the same durability guarantee.
//!
//! Run with `cargo bench -p wal`.

use std::sync::Arc;
use std::time::Duration;

use criterion::{Criterion, criterion_group, criterion_main};
use tempfile::tempdir;
use tokio::runtime::Runtime;
use wal::{Wal, WalConfig};

const APPENDS_PER_ITERATION: u32 = 500;

async fn run_appends(wal: Arc<Wal>) {
    let mut tasks = Vec::new();
    for i in 0..APPENDS_PER_ITERATION {
        let wal = wal.clone();
        tasks.push(tokio::spawn(async move {
            wal.append_durable(format!("bench-entry-{i}").into_bytes())
                .await
                .unwrap();
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

fn bench_per_op_fsync(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    c.bench_function("per_op_fsync_500_appends", |b| {
        b.iter_batched(
            || {
                let dir = tempdir().unwrap();
                let wal = Arc::new(
                    Wal::open(WalConfig {
                        dir: dir.path().to_path_buf(),
                        // No batching: every append gets its own fsync,
                        // simulating the naive "write straight to WAL"
                        // baseline this crate avoids.
                        flush_interval: Duration::from_nanos(1),
                        max_batch: 1,
                        ..WalConfig::default()
                    })
                    .unwrap(),
                );
                (dir, wal)
            },
            |(_dir, wal)| rt.block_on(run_appends(wal)),
            criterion::BatchSize::PerIteration,
        );
    });
}

fn bench_group_commit(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    c.bench_function("group_commit_500_appends", |b| {
        b.iter_batched(
            || {
                let dir = tempdir().unwrap();
                let wal = Arc::new(
                    Wal::open(WalConfig {
                        dir: dir.path().to_path_buf(),
                        flush_interval: Duration::from_micros(100),
                        max_batch: 4096,
                        ..WalConfig::default()
                    })
                    .unwrap(),
                );
                (dir, wal)
            },
            |(_dir, wal)| rt.block_on(run_appends(wal)),
            criterion::BatchSize::PerIteration,
        );
    });
}

criterion_group!(benches, bench_per_op_fsync, bench_group_commit);
criterion_main!(benches);
