# TODO

- **Move leader checkpoint serialization off the matching thread.** The
  largest remaining pause is on the leader: each checkpoint spends about
  4–5 ms serializing engine state (~1.5 MB) on the matching thread. Moving
  that off the matching thread would be the next tail-latency fix.
