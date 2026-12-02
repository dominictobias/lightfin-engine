# EC2 performance experiments

These results record the implementation and workload for each experiment so
future tuning can start from the measurements. See the [EC2 runbook](ec2-cluster.md)
for the cluster setup and load generator.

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
