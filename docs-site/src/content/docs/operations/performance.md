---
title: Performance
description: Read Lightfin throughput and latency measurements in context.
---

The benchmark that matters for a venue is the time to a committed receipt under its actual workload. Load tests should record send-to-commit latency, feed configuration, WAL sync level, and the number of commands outstanding.

## A three-node baseline

The repository records a December 2026 run on three `c6id.2xlarge` hosts in one EC2 placement group, using local NVMe and two-second checkpoints. The workload alternated a resting limit order with a full fill and kept 1,024 commands in flight. Public and private feeds were enabled, and acknowledgements waited for the default `data` sync on a Raft quorum.

The run measured **446,375 committed commands/s** with **18.36 ms send-to-commit at p99.9**. This describes the tested workload and hardware. Reproduce the setup and measure your book depth, order mix, arrival pattern, and tail latency before sizing a deployment.

## Keep the sync level visible

`data` forces WAL data to storage. `all` also forces file metadata. `page-cache` can acknowledge from the operating system's cache and can lose acknowledged records during some host or power failures. On macOS, `barrier` orders writes while leaving the device cache unforced. Compare measurements under the same durability boundary when evaluating configurations.

[Benchmark setup](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/ec2-cluster.md) · [Results and tuning experiments](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/performance-experiments.md) · [Replication and sync guarantees](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#sync-levels-weaken-durable-and-therefore-committed)
