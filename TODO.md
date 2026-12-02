# TODO

## Replication

Automatic failover, snapshot transfer, and failure tests are implemented.
Learner rejoin remains unsupported. See [replication.md](lightfin_engine/docs/replication.md).

## Performance / throughput

The engine is a **single writer** by design: one thread owns every book and the
ledger so the WAL is a single deterministic sequence. Matching for a market
cannot be parallelized without giving that up, so "more throughput" means making
the one hot thread do more per second and keeping everything else off its path —
not adding a different concurrency model.

Where it stands (3-node replicated cluster on c6id.2xlarge, `page-cache` sync,
checkpoints every 2 s): ~780K committed commands/s at 1024–4096 in flight,
p99.9 5.7 ms at 1024; 164 µs p50 at in-flight 1. Already done: `recvmmsg` /
`sendmmsg` batching, packed datagrams (several messages per datagram, protocol
v2), 32 MiB socket buffers, spin-then-sleep idling (`--spin-micros`; a large
value busy-polls), batched raft proposals, background WAL writeback, and a
block-structured in-memory raft log. Measure before picking the next item; the
transport and consensus threads log `max_pass_micros` every 5 s.

- [ ] **Move leader checkpoint serialization off the matching thread.** The
      largest remaining pause is on the leader: each checkpoint spends about
      4–5 ms serializing engine state (~1.5 MB) on the matching thread. Moving
      that off the matching thread would be the next tail-latency fix.

- [ ] **Move feed publishing off the hot thread.** Feed serialization and
      sends for the market and private feeds still run inline in
      `flush_committed` on the matching thread (acks are packed and batched,
      feeds are not packed). Hand committed records to a publisher thread over
      an SPSC ring so the hot thread only does recv → match → journal, or at
      least pack feed events into datagrams the way acks are.

- [ ] **Pin the hot threads.** Run the matching, consensus, and WAL writer
      threads on isolated cores (`isolcpus`, IRQ affinity, `SO_BUSY_POLL`), with
      RSS and hugepages tuned at the OS level. The spin idling already exists;
      this stops the scheduler and interrupts from stealing those cores.

- [ ] **Kernel bypass (extreme end, only after the above).** `io_uring` with
      multishot recv is the pragmatic Rust step; `AF_XDP`/DPDK if chasing
      sub-microsecond.

### Scaling past one core

After the above, per-core `Engine::submit` rate is the hard cap. Scaling beyond
one core means **sharding by market** across engine instances, not threading a
single engine.

### Not doing

- **HTTP / async web frameworks (axum, etc.).** Wrong tool: HTTP-over-TCP adds
  framing bytes, parse CPU, and scheduler jitter, and buys nothing on the
  single-writer matching path. The protocol is intentionally small binary
  messages over UDP, never fragmented across datagrams.
