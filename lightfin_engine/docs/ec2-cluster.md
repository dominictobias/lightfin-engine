# Testing a 3-node Lightfin cluster on Amazon EC2

This walks through standing up the three-node replicated cluster on EC2 and
driving it with `lightfin-loadgen` to measure **committed throughput** and
latency over a real LAN — the number loopback cannot give you honestly (see
`docs/replication-throughput.md`). It is a test/benchmark runbook, not a
production hardening guide; for supervision and rolling upgrades see
`docs/replication.md`.

## What you are measuring, and where to run the load

The remaining bottleneck after the A0/A1 work is the **inter-node quorum round
trip**. Run `lightfin-loadgen` **on the leader host** and target that host's
private address on port 9000. Command ingress stays on the host and consensus
traffic crosses the network to the followers. You do not need a fourth machine.

## 1. Instances

Pick instances with **local NVMe** (so the WAL fsync path is real, not EBS over
the network) and **dedicated vCPUs** (the matching thread and the 2-worker
consensus runtime want real cores, not burstable credits):

- **`c6id.2xlarge`** (8 vCPU, 1×237 GB NVMe) is a good x86 default.
  `c7gd.2xlarge` (Graviton) is cheaper if you build for ARM.
- Three of them, in **one Availability Zone**, placed in a **cluster placement
  group** for the lowest, most consistent inter-node RTT.

Sign in with your AWS console session. This stores temporary credentials and
refreshes them until the session expires. When the browser asks, use an account
user that can launch EC2 and choose **us-east-1**:

```sh
aws login --region us-east-1
export AWS_DEFAULT_REGION=us-east-1
```

Then create the key, the security group, the placement group, and the three
instances. The AMI and the subnet are resolved here rather than pasted in: the
current Amazon Linux 2023 x86 AMI from the public SSM parameter, and the
default VPC's subnet in the first Availability Zone. The key is written to
`~/.ssh/lightfin.pem` (skip `create-key-pair` on a re-run if that file is
already there).

```sh
AMI=$(aws ssm get-parameter \
  --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
  --query Parameter.Value --output text)

SUBNET=$(aws ec2 describe-subnets \
  --filters Name=default-for-az,Values=true \
  --query 'sort_by(Subnets, &AvailabilityZone)[0].SubnetId' \
  --output text)

aws ec2 create-key-pair --key-name lightfin \
  --query KeyMaterial --output text > ~/.ssh/lightfin.pem
chmod 400 ~/.ssh/lightfin.pem

SG=$(aws ec2 create-security-group \
  --group-name lightfin \
  --description "lightfin test cluster" \
  --query GroupId --output text)

aws ec2 create-placement-group --group-name lightfin-pg --strategy cluster

for NAME in lightfin-n1 lightfin-n2 lightfin-n3; do
  aws ec2 run-instances \
    --image-id "$AMI" --instance-type c6id.2xlarge \
    --key-name lightfin --subnet-id "$SUBNET" \
    --security-group-ids "$SG" \
    --associate-public-ip-address \
    --placement GroupName=lightfin-pg \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=$NAME}]" \
    --query 'Instances[0].InstanceId' --output text
done
```

For the Graviton option, use SSM parameter
`al2023-ami-kernel-default-arm64` and `--instance-type c7gd.2xlarge`. Run
section 2 next, before SSHing.

## 2. Networking

One security group, referencing **itself** so the three nodes can reach each
other, plus SSH from your IP:

```sh
export AWS_DEFAULT_REGION=us-east-1
SG=$(aws ec2 describe-security-groups --group-names lightfin \
  --query 'SecurityGroups[0].GroupId' --output text)
MYIP=$(curl -fsS https://checkip.amazonaws.com)

# TCP 7001 = Raft replication plane; UDP 9000 = command plane (NotLeader
# redirects point peers here, so it must be reachable node-to-node).
# Port 22 is limited to the public IP this command sees right now.
aws ec2 authorize-security-group-ingress --group-id "$SG" \
  --protocol tcp --port 7001 --source-group "$SG"
aws ec2 authorize-security-group-ingress --group-id "$SG" \
  --protocol udp --port 9000 --source-group "$SG"
aws ec2 authorize-security-group-ingress --group-id "$SG" \
  --protocol tcp --port 22 --cidr "${MYIP}/32"
```

Wait until the three instances are running, then print their addresses. Private
IPv4s go straight into the `--peer` flags. SSH as `ec2-user` with
`~/.ssh/lightfin.pem` and the public IPv4:

```sh
export AWS_DEFAULT_REGION=us-east-1
IDS=$(aws ec2 describe-instances \
  --filters Name=tag:Name,Values=lightfin-n1,lightfin-n2,lightfin-n3 \
            Name=instance-state-name,Values=pending,running \
  --query 'Reservations[].Instances[].InstanceId' --output text)
aws ec2 wait instance-running --instance-ids $IDS

aws ec2 describe-instances --instance-ids $IDS \
  --query 'Reservations[].Instances[].{Name:Tags[?Key==`Name`]|[0].Value,Private:PrivateIpAddress,Public:PublicIpAddress}' \
  --output table
```

## 3. OS tuning (do this on all three nodes)

The command plane is UDP with no flow control, so the kernel socket buffers must
be large enough to hold a deep in-flight window or datagrams are silently
dropped (the loadgen reports these as `retransmitted prefixes`). Lightfin
requests 32 MiB send and receive buffers on its command socket when the
existing buffers are smaller. The load generator also requests socket
buffers. Linux caps requests at `rmem_max` and `wmem_max`. This benchmark
profile raises those ceilings and the default receive buffer.

```sh
sudo tee /etc/sysctl.d/99-lightfin.conf >/dev/null <<'EOF'
net.core.rmem_max     = 268435456
net.core.rmem_default = 268435456
net.core.wmem_max     = 268435456
EOF
sudo sysctl --system
```

Mount the local NVMe for the data directory (instance store is ephemeral —
fine for a benchmark):

```sh
lsblk                                   # find the instance-store device, e.g. nvme1n1
sudo mkfs.xfs /dev/nvme1n1
sudo mkdir -p /var/lib/lightfin
sudo mount /dev/nvme1n1 /var/lib/lightfin
sudo chown "$USER" /var/lib/lightfin
```

## 4. Build and distribute

`protoc` is a build-time dependency (the Raft prost codec). Build **on one node**
and copy the two binaries + the venue config to the other two (identical AMI =
identical arch):

```sh
# on n1
sudo dnf install -y git gcc protobuf-compiler        # AL2023; apt on Ubuntu
curl https://sh.rustup.rs -sSf | sh -s -- -y && source "$HOME/.cargo/env"
git clone <your-repo> lightfin && cd lightfin/lightfin_engine
cargo build --release -p lightfin-server -p lightfin-loadgen

# Use the same market definitions and command-plane grants on every voter.
cp config/venue.example.toml venue.toml
# Before copying, set source_ips for gateway venue_id 1 to the private IPs
# of the hosts that will run loadgen. Its commands need the trading grant.

for H in <N2_IP> <N3_IP>; do
  scp target/release/lightfin target/release/lightfin-loadgen venue.toml "$H":
  ssh "$H" 'sudo mv lightfin lightfin-loadgen /usr/local/bin/ && mkdir -p ~/cfg && mv venue.toml ~/cfg/'
done
sudo mv target/release/lightfin target/release/lightfin-loadgen /usr/local/bin/
mkdir -p ~/cfg && cp venue.toml ~/cfg/
```

## 5. Start the cluster

Use the private IPs. Raft elects a leader once a quorum is online.
`--flush-micros 200 --max-batch 4096` match the in-repo
benchmark's WAL tuning so the hosted numbers are comparable; start at
`--sync-level page-cache` to isolate the network from fsync, then repeat at
`data`.

```sh
# node 1 — on N1
lightfin --node-id 1 --repl-bind <N1_IP>:7001 --bind <N1_IP>:9000 \
  --config ~/cfg/venue.toml --data-dir /var/lib/lightfin \
  --sync-level page-cache --flush-micros 200 --max-batch 4096 \
  --peer 2=<N2_IP>:7001@<N2_IP>:9000 --peer 3=<N3_IP>:7001@<N3_IP>:9000

# node 2 — on N2
lightfin --node-id 2 --repl-bind <N2_IP>:7001 --bind <N2_IP>:9000 \
  --config ~/cfg/venue.toml --data-dir /var/lib/lightfin \
  --sync-level page-cache --flush-micros 200 --max-batch 4096 \
  --peer 1=<N1_IP>:7001@<N1_IP>:9000 --peer 3=<N3_IP>:7001@<N3_IP>:9000

# node 3 — on N3
lightfin --node-id 3 --repl-bind <N3_IP>:7001 --bind <N3_IP>:9000 \
  --config ~/cfg/venue.toml --data-dir /var/lib/lightfin \
  --sync-level page-cache --flush-micros 200 --max-batch 4096 \
  --peer 1=<N1_IP>:7001@<N1_IP>:9000 --peer 2=<N2_IP>:7001@<N2_IP>:9000
```

For a quick run, background the commands (`nohup … &`). For supervised runs,
follow the [systemd install and health check](replication.md#deployment-with-systemd)
and use a service drop-in to set the benchmark flags. The serving leader logs
`leadership established; serving command plane` after its election. Use the
[health probe](replication.md#check-cluster-health) to identify the current leader.

## 6. Drive the load (on the leader node)

The loadgen's defaults match market 1 (BTC-USD) of `venue.example.toml`. It
funds two accounts, discovers the leader (following `NotLeader`), then drives an
alternating maker/taker limit workload and reports committed throughput +
latency:

```sh
# On the current leader. --peers lets it re-find the leader after a failover.
lightfin-loadgen --target <LEADER_IP>:9000 \
  --peers <N1_IP>:9000,<N2_IP>:9000,<N3_IP>:9000 \
  --commands 5000000 --warmup 100000 --in-flight 4096
```

Output:

```
committed 5000000 commands in 118.273s = 42275/s
send→Committed latency at in-flight=4096: p50=… p90=… p99=… p99.9=… max=… µs
retransmitted prefixes: 0, NotLeader redirects: 0
```

Reading it:

- **Throughput** is the headline (committed/s over the real quorum round trip).
- **Latency is measured at the in-flight depth** — each command queues behind up
  to `in_flight` others, so it tracks `in_flight / throughput`, not the unloaded
  round trip. For the minimal send→commit latency, run a short
  `--in-flight 1 --commands 2000` pass.
- **`retransmitted prefixes` must be ~0.** Non-zero means the node's UDP ingress
  is dropping datagrams: lower `--in-flight`, or confirm the step-3 sysctls
  applied. **Do not trust a number taken with drops.**

## 7. Sweep the axes that matter

- **Sync level:** `--sync-level page-cache` (network-bound) vs `data` (real
  NVMe fsync on every node). The gap is the durability cost on your disks.
- **In-flight depth:** raise `--in-flight` until throughput plateaus (the point
  where the pipeline is full); the plateau is the real ceiling. Keep an eye on
  `retransmitted prefixes`.
- **Placement:** cluster placement group (same rack) vs instances spread across
  AZs — quantifies how much RTT the failure-domain spread costs.
- **Instance type / transport:** this is the clean, isolated setup for the
  transport bake-off (current tuned-TCP vs QUIC vs Aeron). Hold everything else
  fixed and swap only the replication transport.

## 8. Teardown

```sh
export AWS_DEFAULT_REGION=us-east-1
IDS=$(aws ec2 describe-instances \
  --filters Name=tag:Name,Values=lightfin-n1,lightfin-n2,lightfin-n3 \
            Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'Reservations[].Instances[].InstanceId' --output text)
aws ec2 terminate-instances --instance-ids $IDS
aws ec2 wait instance-terminated --instance-ids $IDS
aws ec2 delete-placement-group --group-name lightfin-pg
```

The `lightfin` key pair and security group stay behind so the next run can
reuse `~/.ssh/lightfin.pem`. Delete them when you want the account clean:

```sh
aws ec2 delete-key-pair --key-name lightfin
aws ec2 delete-security-group --group-name lightfin
```

Instance-store NVMe is ephemeral, so terminating the instances discards the WAL
— intended for a throwaway benchmark cluster.
