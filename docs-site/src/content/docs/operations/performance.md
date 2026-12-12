---
title: Performance
description: Read Lightfin throughput and latency measurements in context.
---

The benchmark that matters for a venue is the time to a committed receipt under its actual workload. Load tests should record send-to-commit latency, feed configuration, WAL sync level, and the number of commands outstanding.

## WAL sync levels

Lightfin writes commands to its write-ahead log (WAL) in batches. In a Raft cluster, both modes require a quorum (two of three voters in the benchmark below). The sync level determines what each voter must finish before its copy counts toward that quorum.

| Sync level | What a committed receipt means | What survives a failure |
| --- | --- | --- |
| `--sync-level data` (default) | A quorum has forced the WAL batch to persistent storage. | The acknowledged batch survives a process crash, an OS crash, or a power loss as long as storage retains the synced data. |
| `--sync-level page-cache` | A quorum has written the WAL batch into the operating system's file cache in RAM. The OS can write it to storage later. | An engine process crash leaves the OS cache intact. An OS crash or power loss can discard recent writes still in that cache. If failover proceeds without a replica that still has those writes, acknowledged commands can be lost. |

`page-cache` removes the wait for each WAL batch to reach storage. The faster benchmark results below therefore measure a weaker durability guarantee. Compare host profiles at the same sync level to isolate the effect of host tuning.

If an OS crash or power loss discards acknowledged `page-cache` writes, follow [the recovery runbook to pause trading, compare engine and venue records, and reopen ingress](../recovery/#recover-after-losing-acknowledged-commands).

`all` also forces file metadata. On macOS, `barrier` orders writes at the device while leaving the device cache unforced. On other platforms, `barrier` behaves like `data`.

## Three-node EC2 benchmark

The 12 December 2026 comparison used three `c6id.2xlarge` hosts in one EC2 placement group, local NVMe, and two-second checkpoints. Every run used both packed UDP feeds and kept 1,024 commands in flight. The workload alternated resting BTC/USD limit orders with orders that filled them completely. Latency measures the time from sending a command to receiving its Raft quorum acknowledgement.

| Host profile | WAL sync | Committed commands/s | Median send-to-commit | p99 send-to-commit |
| --- | --- | ---: | ---: | ---: |
| Baseline | `data` (default) | 504,829–509,285 | 1.901–1.923 ms | 2.676–2.719 ms |
| Core isolation | `data` | 528,159–535,089 | 1.870–1.905 ms | 2.303–2.314 ms |
| Full host tuning | `data` | 534,755–536,253 | 1.871 ms | 2.247–2.397 ms |
| Baseline | `page-cache` | 637,080–660,881 | 1.465–1.513 ms | 2.630–2.733 ms |
| Core isolation | `page-cache` | 736,478–756,272 | 1.337–1.454 ms | 1.991–2.035 ms |
| Full host tuning | `page-cache` | 786,054–792,143 | 1.256–1.270 ms | 1.880–1.900 ms |

Each row covers two runs. For `data` sync, core isolation captured most of the full profile’s throughput gain. The full profile also changed ENA queues, IRQ affinity, kernel busy polling, and transparent huge pages. The benchmark applied these settings separately from Ansible. Reproduce the workload and measure your own book depth, order mix, arrival pattern, and feed receivers before sizing a deployment. [Per-trial results and feed counts](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/performance-experiments.md#host-tuning-with-both-feeds-enabled)

[Benchmark setup](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/ec2-cluster.md) · [Results and tuning experiments](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/performance-experiments.md) · [Replication and sync guarantees](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#sync-levels-weaken-durable-and-therefore-committed)
