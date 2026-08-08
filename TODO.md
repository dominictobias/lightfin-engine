# TODO

## Performance / throughput

The engine is a **single writer** by design: one thread owns every book and the
ledger so the WAL is a single deterministic sequence. Matching for a market
cannot be parallelized without giving that up, so "more throughput" means making
the one hot thread do more per second and keeping everything else off its path —
not adding a different concurrency model. The current single-threaded poll loop
in `crates/server` is the right *shape*; the items below raise its ceiling.

Measure first: the bottleneck is one of syscalls, matching CPU, or fsync. The
list is roughly in order of impact.

- [ ] **Batch the ingress/egress syscalls (biggest win).** `UdpServer::poll`
      currently does one `recv_from` and one `send_to` per datagram. On Linux,
      `recvmmsg`/`sendmmsg` move a whole batch per syscall; `receive_batch`
      (256) already bounds the batch. Change lives in the **transport** crate;
      guard behind a Linux `cfg` and keep the per-datagram path as the portable
      fallback (macOS dev machines have no `recvmmsg`).

- [ ] **Dedicated, pinned core with a busy-poll mode.** Add a `--busy-poll`
      server flag that spins instead of `sleep(idle_micros)`, intended to run on
      an isolated CPU (`isolcpus`, IRQ affinity, `SO_BUSY_POLL`). Trades a burned
      core for latency + throughput. The design already anticipates the
      deployment owning its idle strategy.

- [ ] **Move I/O off the hot thread.** Feed publishing (serialize + `send_to`
      for both the market and private feeds) and response sending run inline in
      `flush_durable` on the matching thread today. Hand durable records to a
      publisher thread over an SPSC ring so the hot thread only does
      recv → match → journal. The WAL fsync is already offloaded to the
      group-commit thread; this finishes that idea.

- [ ] **Socket / NIC tuning.** Larger `SO_RCVBUF`/`SO_SNDBUF` so bursts don't
      drop under load; RSS, IRQ affinity, hugepages at the OS level.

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
  single-writer matching path. The protocol is intentionally one UDP datagram
  per message.
