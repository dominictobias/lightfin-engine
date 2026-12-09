# Lightfin Engine

Lightfin is a low-latency order matching and execution engine written in Rust. A single writer handles price-time priority matching across markets. Each sequenced command records its complete outcome in the write-ahead log (WAL), and recovery applies the same recorded transitions as the live engine.

**Lightfin is pre-alpha and under active development.** The wire protocol, configuration, and on-disk formats may change. See the [development roadmap](TODO.md).

## What it supports

- Limit and protected market orders with GTC, IOC, or FOK where applicable, plus post-only limit orders and cancel-newest self-trade prevention.
- Standalone operation or a three-node Raft cluster with automatic leader failover. Acknowledgements and feed events wait for local commit in standalone mode and quorum commit in a cluster.
- FIX Simple Binary Encoding (SBE) over UDP for trusted venue gateways, with sequenced public market-data and private account feeds. The Rust, Go, and JVM venue SDKs provide command batching, retries, leader discovery, and a durable command log.

Lightfin matches orders and publishes replayable executions for spot and derivatives. The venue owns pre-trade authorization, user balances, positions, fees, and settlement for every market. [Venue clearing](lightfin_engine/docs/venue-cleared-matching.md) · [Derivatives integration](lightfin_engine/docs/derivatives-integration.md)

The venue gateway handles user authentication, rate limits, and any public REST, WebSocket, or FIX API. [Gateway protocol](lightfin_engine/docs/protocol.md)

## System architecture

```mermaid
flowchart TB
    venue["Venue gateway<br/>REST, WebSocket, FIX"]

    subgraph trading["Availability Zone A · Three-node Lightfin cluster"]
        leader["Engine voter<br/>Current leader"]
        follower1["Engine voter<br/>Follower"]
        follower2["Engine voter<br/>Follower"]
        leader <-->|Raft over TCP| follower1
        leader <-->|Raft over TCP| follower2
    end

    subgraph recovery["Availability Zone B · Operations and recovery"]
        ops["Operations host<br/>Lightfin Admin<br/>Scheduled retention"]
        vault[("Recovery vault<br/>Checkpoints and committed WAL")]
        ops <-->|Publish and read archives| vault
    end

    venue <-->|"SBE over UDP<br/>Commands, committed acks and feeds"| leader
    follower1 -.->|Point-in-time voter image| ops
```

The Availability Zone layout follows the EC2 recovery drill. The leader waits for a two-voter quorum before sending acknowledgements or publishing feed events. Lightfin Admin polls all three voters. After cluster loss, operators restore from a verified vault archive and reconcile the recovered state against the venue's records. [Raft replication](lightfin_engine/docs/replication.md) · [Cluster-loss recovery](lightfin_engine/docs/cluster-recovery.md)

## Measured on Amazon EC2

The 2 December 2026 benchmarks ran on three `c6id.2xlarge` instances in one cluster placement group in `us-east-1a`, with local NVMe WAL storage and checkpoints every two seconds. The load generator ran on the leader and alternated resting limit orders with orders that fully filled them. It measured throughput and latency from command acknowledgements after inter-host Raft quorum commit.

| Benchmark configuration                  | WAL sync     | Committed commands/s | Send-to-commit p99.9 |
| ---------------------------------------- | ------------ | -------------------: | -------------------: |
| Feeds disabled, experimental host tuning | `page-cache` |      750,408–781,879 |         3.56–5.49 ms |
| Packed public and private feeds          | `page-cache` |      487,911–504,762 |         9.64–9.90 ms |
| Packed public and private feeds          | `data`       |              446,375 |             18.36 ms |

All rows used 1,024 commands in flight. The two `page-cache` rows each summarize two runs, while the `data` row shows one run. With one command in flight, CPU isolation, feeds disabled, and `page-cache` sync, median send-to-commit latency was 115–117 µs. [EC2 measurements](lightfin_engine/docs/performance-experiments.md) · [Benchmark runbook](lightfin_engine/docs/ec2-cluster.md)

The default `data` mode forces WAL data to storage on a quorum before acknowledgement. In `page-cache` mode, a quorum can acknowledge from the OS page cache, so some host or power failures can lose acknowledged commands. [Durability model](lightfin_engine/docs/replication.md#sync-levels-weaken-durable-and-therefore-committed)

## Run locally

Install Rust with Cargo and the Protocol Buffers compiler (`protoc`). The venue example also requires Go 1.26 or newer.

From the repository root, start a standalone engine with both feeds enabled.

```sh
cd lightfin_engine
cargo run --release -p lightfin-server -- \
  --config config/venue.example.toml --data-dir ./data/quickstart \
  --bind 127.0.0.1:9000 --market-data 127.0.0.1:9101 \
  --private-data 127.0.0.1:9102
```

In a second terminal at the repository root, run the Go example gateway. It submits two authorized BTC/USD orders and prints their committed outcomes and execution events. The recovery demo also posts the trade to a venue-owned ledger. For a Cargo-only walkthrough, use the Rust SDK example. [Go venue example](venue_go_example/README.md) · [Rust venue example](sdk/rust/README.md#run-the-example)

```sh
cd venue_go_example
go run . --engine 127.0.0.1:9000 --command-log ./venue.outbox
```

Run the engine and Rust SDK tests with `cargo test --workspace --release` from `lightfin_engine/`, the Go SDK tests with `go test ./...` from `sdk/go/`, and the JVM SDK tests with `./gradlew test` from `sdk/jvm/`.

## Documentation

- [Engine architecture and recovery](lightfin_engine/docs/engine.md)
- [Raft replication, failover, and deployment](lightfin_engine/docs/replication.md)
- [Admin dashboard](lightfin_engine/docs/admin-dashboard.md)
- [Rust venue SDK](sdk/rust/README.md)
- [Go venue SDK and C ABI](sdk/go/README.md)
- [JVM venue SDK for Java and Kotlin](sdk/jvm/README.md)
- [Go venue example](venue_go_example/README.md)
