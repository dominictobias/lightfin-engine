# Performance experiments

These results record the implementation and workload for each experiment so
future tuning can start from the measurements. The [EC2 runbook](ec2-cluster.md)
covers cluster setup and load generation on separate hosts.

## Public and private feed publishing

The 2 December 2026 comparisons started from `1fd141d` and used three
`c6id.2xlarge` voters in a cluster placement group in `us-east-1a`. They ran
Amazon Linux 2023 with kernel 6.18.62 and release binaries built with Rust
1.100.1. The load generator ran on voter 1, the forced leader. Voter 3 received
and counted both feeds over the LAN. Each trial used fresh instance-store
NVMe data directories, eight million measured commands, a 100,000-command
warmup, 1,024 in flight, `page-cache` WAL sync, and two-second checkpoints.
The run order was baseline, send batching, packing, packing, send batching,
baseline. The feed and CPU comparisons all used `--flush-micros 200`,
`--max-batch 4096`, and `--spin-micros 1000`.

| Feed implementation | Committed commands/s | Send-to-commit p99.9 |
| --- | ---: | ---: |
| One event per `send_to` | 150,799 / 155,408 | 15.985 / 15.710 ms |
| One event per datagram, `sendmmsg` | 155,480 / 168,933 | 16.239 / 14.886 ms |
| Multiple events per datagram, `sendmmsg` | 504,762 / 487,911 | 9.642 / 9.898 ms |

Keep packing. Mean throughput increased 3.24× and mean p99.9 fell 38%. The
receiver saw all 8,100,000 public and 16,200,002 private events in each packed
run, including the warmup and funding. Packing reduced the total feed datagram
count by about 92% per trial. Command retransmits and leader redirects were
zero throughout. Batching sends while keeping one event per datagram gave a
much smaller throughput gain and inconsistent tail latency.

One additional pair used `data` sync on the NVMe volumes and four million
measured commands at 1,024 in flight. Packing raised throughput from 156,812
to 446,375 commands/s and reduced median send-to-commit latency from 6.416
to 2.116 ms. In this pair, p99.9 rose from 17.531 to 18.363 ms. The receiver
saw all expected feed events in both runs.

## CPU isolation and multishot UDP receive

These comparisons used the same cluster, fresh NVMe directories, `page-cache`
WAL sync, two-second checkpoints, and disabled feeds. Each configuration ran
twice at 1,024 in flight with 12 million measured commands and a
100,000-command warmup, and twice at one in flight with 30,000 measured commands
and a 1,000-command warmup.

- **Core isolation** put CPUs `1–3,5–7` in an isolated cgroup v2 cpuset on
  each node. The matching thread ran on CPU 2, the consensus thread on CPU 1,
  and the WAL flusher on CPU 7. The consensus I/O workers could use CPUs 5 and
  7, the load generator used CPU 3, and CPUs 0 and 4 handled housekeeping.
- **Full host tuning** added two ENA RSS queues, requested ENA IRQ affinity
  on CPUs 0 and 4 with `irqbalance` stopped, set `net.core.busy_read` and
  `net.core.busy_poll` to 50 µs, and set transparent huge pages to `always`.
- **Multishot receive** used `io_uring` `RecvMsgMulti` with a provided buffer
  ring and deferred task work for command ingress. The control used `recvmmsg`.

| Setup | Commands/s at 1,024 | p99.9 at 1,024 | p50 at one | p99.9 at one |
| --- | ---: | ---: | ---: | ---: |
| Baseline | 614,021 / 582,244 | 4.332 / 5.015 ms | 125 / 128 µs | 188 / 191 µs |
| Core isolation | 654,442 / 747,031 | 4.223 / 3.607 ms | 117 / 115 µs | 181 / 162 µs |
| Full host tuning | 750,408 / 781,879 | 5.486 / 3.560 ms | 152 / 164 µs | 245 / 250 µs |
| Multishot receive | 611,396 / 638,286 | 5.104 / 7.178 ms | 128 / 127 µs | 191 / 186 µs |

Core isolation raised mean throughput 17% and lowered mean loaded p99.9
16%. Use the CPU layout above as a benchmark profile for this instance type.
The full host-tuning bundle raised loaded throughput 28% while increasing
single-command p50 25% and p99.9 31%. The latency regression ruled out the
full bundle. Multishot receive gained 4.5% in mean throughput and raised
loaded p99.9 31%, so retain `recvmmsg`. All runs had zero retransmitted command
prefixes and leader redirects.

### Reproduce core isolation on this benchmark topology

On each disposable benchmark node, create the isolated partition. After
leader election, move the server PID in and pin its existing threads. Set
`server_pid` to the PID of the Lightfin process on that node.

```sh
partition=/sys/fs/cgroup/lightfin-bench
sudo sh -eu -c '
  echo +cpuset > /sys/fs/cgroup/cgroup.subtree_control
  mkdir "$1"
  echo 0 > "$1/cpuset.mems"
  echo 1-3,5-7 > "$1/cpuset.cpus"
  echo 1-3,5-7 > "$1/cpuset.cpus.exclusive"
  echo isolated > "$1/cpuset.cpus.partition"
  echo "$2" > "$1/cgroup.procs"
' sh "$partition" "$server_pid"

for task in /proc/"$server_pid"/task/*; do
  tid=${task##*/}
  case "$(cat "$task/comm")" in
    lightfin-consen*) cpus=1 ;;
    wal-flusher) cpus=7 ;;
    *) if [ "$tid" = "$server_pid" ]; then cpus=2; else cpus=5,7; fi ;;
  esac
  taskset -pc "$cpus" "$tid"
done
```

On the leader, open a separate shell. Set `partition` as above, move the shell
with `sudo sh -c "echo $$ > $partition/cgroup.procs"`, and prefix the load
generator command with `taskset -c 3`. Use this profile for a fixed-leader run
because affinity applies to the thread IDs present when the commands run.

## Host tuning with both feeds enabled

On 12 December 2026, three `c6id.2xlarge` voters ran in one cluster placement
group in `us-east-1a`, using Amazon Linux 2023, kernel `6.18.65`, and release
binaries built from `c562af1` with Rust `1.100.1`. Every trial used fresh
WAL directories on instance-store NVMe formatted with XFS, two-second
checkpoints, a 32 MiB default UDP receive buffer, and
`--flush-micros 200 --max-batch 4096 --spin-micros 1000`. Loadgen kept 1,024
commands in flight on the fixed leader and alternated
resting BTC/USD orders with orders that filled them completely. Voter 3
received both packed feeds over the LAN.

Each measured trial ran eight million commands after a 100,000-command
warmup. The baseline left host tuning at OS defaults. The core isolation
and full host tuning profiles used the CPU layout and Linux settings
described above. The full profile set two combined ENA queues, requested IRQ
affinity on CPUs 0 and 4, set busy polling to 50 µs, and enabled transparent huge
pages for all eligible mappings. Host tuning was applied separately from Ansible.

Run order was baseline, core isolation, full host tuning, full host tuning,
core isolation, baseline, with one run per sync level in each block. Values
in each row preserve trial order. Latency is send-to-commit at 1,024 commands
in flight.

| Host profile | WAL sync | Committed commands/s | Median | p99 |
| --- | --- | ---: | ---: | ---: |
| Baseline | `data` | 504,829 / 509,285 | 1.901 / 1.923 ms | 2.719 / 2.676 ms |
| Core isolation | `data` | 528,159 / 535,089 | 1.905 / 1.870 ms | 2.303 / 2.314 ms |
| Full host tuning | `data` | 536,253 / 534,755 | 1.871 / 1.871 ms | 2.247 / 2.397 ms |
| Baseline | `page-cache` | 660,881 / 637,080 | 1.465 / 1.513 ms | 2.630 / 2.733 ms |
| Core isolation | `page-cache` | 756,272 / 736,478 | 1.337 / 1.454 ms | 1.991 / 2.035 ms |
| Full host tuning | `page-cache` | 786,054 / 792,143 | 1.270 / 1.256 ms | 1.900 / 1.880 ms |

With `data` sync, full host tuning raised mean throughput 5.6% over baseline
and lowered the mean of the two p99 readings 13.9%. Core isolation alone raised
throughput 4.8% and lowered p99 by 14.4% on the same basis. With `page-cache`,
full tuning raised mean throughput 21.6% and lowered mean trial p99 by 29.5%.
Core isolation alone raised throughput 15.0% and lowered mean trial p99 by
24.9%. These are loaded measurements. The earlier one-command trials used
disabled feeds and measured a different workload.

All 12 trials had zero command retransmits and leader redirects. The receiver
counted unique packet sequences across warmup and measurement and saw all
8,100,000 expected public events each time. It saw all 12,150,000 expected
private events in 11 trials and missed 48 in the second core isolation
`data` trial.

## Background leader checkpoint serialization

The matching thread cloned committed engine state and handed it to a Tokio
blocking worker for checkpoint serialization.
Two baseline runs and two candidate runs on the same three `c6id.2xlarge`
instances each measured 15 million commands at 1,024 in flight, with `page-cache`
WAL sync and two-second checkpoints. All four runs reported zero retransmitted
prefixes and zero leader redirects.

| Version | Committed commands/s | Send-to-commit p99.9 |
| --- | ---: | ---: |
| Inline serialization | 732,906 / 751,499 | 3.710 / 3.565 ms |
| Background serialization | 691,797 / 713,807 | 4.324 / 4.170 ms |

Mean throughput fell 5.3% and mean p99.9 rose 16.8%. Commit `1fd141d`
removed the TODO after the experiment. The matching thread still serializes
checkpoints inline.

## Deep books with data sync

Use a fresh benchmark cluster and pass the same venue TOML to the server and
`lightfin-loadgen --book-config`. The load generator funds two accounts in
every configured asset and seeds both sides of every market. The lowest bid
uses the market's minimum price (one tick when the collar has no floor), and
the spread is one tick. Orders use the configured minimum quantity. Set
`--levels` and `--orders-per-level` to size the book within the market's price
collar and capacity.

Each round visits every market. For each market it cancels and replaces an
order away from the best price, fills one best-price maker, then replenishes
the best price. Rounds alternate bid and ask sides. Each committed response
must report the expected cancel, fill, or resting order. Funding, seeding,
and warmup are excluded from the throughput and latency samples.

Start all three voters with `--sync-level data --checkpoint-secs 2` and both
feed destinations. Start a receiver for each feed before running loadgen.

```sh
lightfin-loadgen --target "$leader" --peers "$voters" \
  --book-config benchmark.toml --levels 64 --orders-per-level 16 \
  --warmup 65536 --commands 1572864 --in-flight 1024
```

To measure feed loss, decode packed datagrams and count unique feed packet
sequences in the measured WAL range printed by loadgen. Use a single leader
epoch and choose warmup and measured counts divisible by four. Expect one
public event per measured command and six private events per four measured
commands. Subtract the number of unique events received from the expected
count to include missing events at either end of the window.

Find `checkpoint requested` records on the leader with `applied` in the
measured WAL range, then add `quiesce_micros` and `serialize_micros` to measure
the intake pause. Check for skipped checkpoints. The corresponding `committed
checkpoint published` record reports the consensus thread's WAL barrier and
snapshot write separately.

### Three-voter loopback results

On 4 December 2026, three release-mode voters, loadgen, and both receivers ran
on one Apple silicon Mac (`Mac16,6`, 16 CPUs, 64 GiB RAM, macOS 27.2.1).
Each trial used fresh WAL directories, `--flush-micros 200 --max-batch 4096`,
and the command above. The synthetic venue had 32 markets with distinct base
assets and one shared quote asset. All markets used a 0.01 tick, a 0.0001 lot,
a 0.01 minimum order, and capacity for 4,096 orders at 256 prices. The price
floor for market `i` was `100 + 10 × i`, with IDs from 1 to 32 and no ceiling.
Seeding placed 2,048 orders per market, or 65,536 in total.

| Trial | Committed commands/s | Send-to-commit p99.9 | Missing public / private events | Leader intake pause p50 / max | Longest checkpoint barrier and snapshot write |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 23,218 | 616.3 ms | 0 / 0 | 25.5 / 80.1 ms | 59.8 ms |
| 2 | 22,010 | 752.5 ms | 0 / 0 | 23.8 / 64.3 ms | 606.5 ms |

Each trial received all 1,572,864 public events and 2,359,296 private events
in its measured window. The leader completed 34 and 36 checkpoints during
the measured windows, respectively. It skipped one checkpoint during the
first trial's warmup. Loadgen retried eight and ten in-flight prefixes over
the full trials and reported zero leader redirects. The figures describe
the shared-host loopback and local storage setup.

### Three-voter EC2 comparison

On 4 December 2026, three `c6id.2xlarge` voters ran in one cluster placement
group in `us-east-1a`, with Amazon Linux 2023, kernel `6.18.65`, and release
binaries built with Rust `1.100.1`. Each voter used an XFS filesystem on its
instance-store NVMe. Loadgen ran on voter 1, the fixed leader, and voter 3
received both packed feeds over the LAN. Each run used fresh WAL directories,
`--sync-level data --flush-micros 200 --max-batch 4096 --spin-micros 1000`,
two-second checkpoints, and 32 MiB UDP receive buffers. Each measured
8,388,608 commands after a 131,072-command warmup, at 1,024 in flight.

All trials used the 32-market fixture above. The alternating control traded
market 1 at price 110.63 and quantity 0.01. Both mixed workloads ran across
all 32 markets with 16 resting orders per level and the same cancel, fill,
and replenishment mix. The shallow workload used two levels per side (2,048
resting orders in total), and the deep workload used 64 (65,536 total). Run
order was alternating, shallow, deep, deep, shallow, alternating.

| Workload | Committed commands/s | Send-to-commit p99.9 | Longest leader intake pause during load |
| --- | ---: | ---: | ---: |
| Alternating rest/fill | 516,162 / 497,018 | 11.949 / 12.170 ms | 5.223 / 6.593 ms |
| Shallow mixed books | 517,553 / 484,431 | 11.965 / 12.273 ms | 5.754 / 7.141 ms |
| Deep mixed books | 478,994 / 466,166 | 15.433 / 16.581 ms | 15.243 / 16.214 ms |

The deep workload averaged **472,580 committed commands/s**, 5.7% below the
shallow workload's 500,992. The mean of the two p99.9 readings rose 32%.
The largest shallow and deep snapshots were 1.57 MB and 4.05 MB. Intake
pauses include quiescing and serializing state on the leader and exclude
checkpoint requests at the final measured WAL index, which can recur when
the cluster is idle. The second alternating trial's receiver missed 4,207
of 16,777,216 private feed events (0.025%). The other trials received every
expected event on both feeds. All trials had zero retransmitted command
prefixes, leader redirects, and skipped checkpoints during load.

## Committed market cutoff and emergency cancel

The cutoff has two distinct measurements. The pause receipt reports the
committed boundary after which the market rejects new places and
amendments. The drain finishes when every individual cancel has a
committed receipt. The venue keeps the admission fence and continues to
cover working orders until it applies the corresponding WAL records.
[Pause, drain, and retire a book](derivatives-integration.md#pause-drain-and-retire-a-book)

Run on a fresh benchmark log with the same venue TOML on all voters.
Grant the load generator's gateway both `trading` and
`market_administration`. Use a dedicated test market with enough order
and price-level capacity. The load generator seeds both sides, waits for
all placements to commit, and then sends `SetMarketStatus(Paused)`.
After the pause receipt it submits one cancel per seeded order using
the owning gateway and account. It checks the ID and cancelled quantity
on every receipt and verifies the empty book by committing retirement.

```sh
lightfin-loadgen --target "$leader" --peers "$voters" \
  --book-config benchmark.toml --market-id 1 --levels 64 \
  --orders-per-level 16 --in-flight 1024 --pause-and-drain
```

The driver reports pause send-to-commit latency, the elapsed time from
the start of the cutoff phase to the last cancel acknowledgement, and
individual cancel latency percentiles. Seeding and retirement are
outside the measured interval. The benchmark driver is the only sender
to the measured book. For a venue rehearsal, also time fencing across
its actual gateways and applying private replay through the last cancel.
Use venue depths, concurrent command load, checkpoint settings, feed
destinations, and failover conditions that match its deployment.

### Three-voter loopback results

On 10 December 2026, three voters and the load generator ran on one
Apple silicon Mac with macOS 27.2.1, Rust 1.100.0 release builds, and
fresh local WAL directories. Voters used `--sync-level data
--flush-micros 200 --max-batch 4096`, with feeds and checkpoints disabled.
The benchmark used 1,024 commands in flight. One synthetic futures market
had a 0.01 tick, a one-contract lot, one million order slots, and 100,000
price levels. Each price level held 16 orders. The first two depths match
the per-market depths of the earlier shallow and deep fixtures. The two
larger depths measure a larger single market and the order-slot limit.

| Orders in one market | Levels per side | Trials | Pause receipt (ms) | Cancel receipt p99.9 (ms) | Cutoff to all cancel receipts (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 2 | 3 | 8.36–11.85 | 20.19–24.30 | 0.029–0.036 |
| 2,048 | 64 | 3 | 8.03–25.02 | 41.48–52.64 | 0.084–0.097 |
| 65,536 | 2,048 | 3 | 7.29–8.11 | 61.86–78.86 | 2.70–2.83 |
| 1,000,000 | 31,250 | 1 | 12.00 | 644.30 | 43.04 |

Ranges span the trials at each depth. All trials verified committed
retirement. The million-order drain retransmitted five prefixes.
Pause and drain reported zero leader redirects in these trials.

Three more 65,536-order trials added a separate gateway with 1,024
alternating maker/taker commands in flight in a second market throughout
seeding and drain. Pause receipts took 30.54–32.67 ms. The cutoff to all
cancel receipts took 2.90–3.65 s. Cancel receipt p99.9 ranged from
63.45 ms to 683.56 ms. The slowest drain retransmitted two prefixes.
All three verified committed retirement and had zero leader redirects.

The pause sets a single WAL boundary. The drain takes one committed
command per resting order, so its elapsed time grows with depth and can
lag the pause by seconds. These results establish a loopback baseline.
A venue-specific pass/fail decision requires its book depths and separate
budgets for stopping matching and clearing working orders.

If a venue misses its pause budget, measure gateway fencing, sequencer
wait, and commit separately before evaluating a faster path to sequence
the stop. If it misses its drain budget, evaluate a bounded sequenced
cancel batch with an explicit authorization scope and an outcome for each
target order. Cap work by order count and encoded WAL size, and preserve
the results for replay and retry across leader changes.

## Dashboard collection overhead

On 4 December 2026, three `c6id.2xlarge` voters ran in one cluster placement
group in `us-east-1a`. A separate `c6i.large` operations host ran
`lightfin-admin` when collection was on. All four used Amazon Linux 2023
with kernel 6.18.65 and release binaries from `bcdbccf` built with Rust
1.100.1. The voters used fresh XFS directories on instance-store NVMe for
every trial. Voter 1 was the fixed leader and ran loadgen.

Each trial used the [deep-book fixture](#deep-books-with-data-sync) with 32
markets, 64 price levels per side, and 16 resting orders per level. The
workload mixed cancels, fills, and replenishment. After seeding 65,536 orders
and warming up for 131,072 commands, loadgen measured 16,777,216 committed
commands at 1,024 in flight. The voters used `--sync-level data`,
`--flush-micros 200`, `--max-batch 4096`, `--spin-micros 1000`, two-second
checkpoints, and 32 MiB UDP receive buffers.

Both packed feeds were enabled throughout. Voter 3 counted public events
and the operations host counted private events. The private receiver
published a benchmark projection report about once per second, using the
last complete WAL record it could identify in the contiguous event stream.
That report supplied a cursor and timestamp. Each voter forwarded its
checkpoint journal records to the operations host for atomic replacement
of the dashboard input file. Reporting and forwarding ran with collection
off and on. Enabled trials used the default five-second collector interval
and verified the samples through the local `/api/status` cache.

| Trial | Collection | Committed commands/s | Send-to-commit p99.9 | Missing private events |
| ---: | --- | ---: | ---: | ---: |
| 1 | Off | 489,437 | 17.982 ms | 0 |
| 2 | On | 466,990 | 18.623 ms | 0 |
| 3 | On | 454,316 | 17.692 ms | 216 |
| 4 | Off | 465,192 | 20.463 ms | 0 |
| 5 | Off | 489,594 | 18.441 ms | 0 |
| 6 | On | 486,012 | 17.733 ms | 0 |
| 7 | On | 485,940 | 15.296 ms | 252 |
| 8 | Off | 484,075 | 17.750 ms | 0 |

Mean throughput was **482,075 commands/s off** and **473,315 on** (−1.8%).
Mean trial p99.9 was **18.659 ms off** and **17.336 ms on** (−7.1%). Both
differences were within the observed run-to-run spread. Across adjacent
off/on pairs, the throughput change ranged from −4.6% to +0.4% and the
p99.9 change ranged from −13.8% to +3.6%.

All 28 collector samples during measured load contained health replies from
all three voters, a checkpoint, and a projection cursor. Samples were
5.001–5.006 seconds apart within each trial. Each trial expected 16,777,216
public events and 25,165,824 private events. The public receiver saw every
event. In trials 3 and 7, the reported cursor stopped at the first
private-feed gap. All eight trials had zero retransmitted command prefixes,
leader redirects, and skipped leader checkpoints during measured load.

## WAL record encoding buffer

The engine uses a reusable 8 KiB buffer to encode each sequenced command.
This eliminates the temporary vector allocation before copying the written
bytes into the journal's owned payload. Postcard stops encoding when the
buffer fills, and an oversized placement or amendment is journaled as an
`OrderWorkLimit` rejection.

The `order_hot_path` release benchmark compared `ad719c2` with the reusable
buffer on macOS arm64, using local WAL storage with `data` sync. Criterion
used a one-second warmup, a two-second measurement window and 12 samples per
case. It detected no timing change in any case (all p-values ≥ 0.54). The
rest-and-fill pair measured 1.59 µs before and 1.54 µs after. The 256-maker
sweep followed by an IOC probe measured 14.33 µs before and 14.59 µs after.

```sh
cargo bench -p lightfin-engine --bench order_hot_path -- \
  --warm-up-time 1 --measurement-time 2 --sample-size 12
```
