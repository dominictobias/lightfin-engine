# Testing a 3-node Lightfin cluster on Amazon EC2

This walks through standing up the three-node replicated cluster on EC2 and
driving it with `lightfin-loadgen` to measure **committed throughput** and
latency over a real LAN — the number loopback cannot give you honestly (see
`docs/replication-throughput.md`). It is a test/benchmark runbook, not a
production hardening guide. For persistent storage and rolling upgrades, see
the [Ansible deployment guide](../../docs-site/src/content/docs/operations/deploy.md).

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

## 3. Prepare the benchmark disks

On each host, use `lsblk -o NAME,SIZE,FSTYPE,UUID,MOUNTPOINTS` to identify its
empty instance-store NVMe device. Run `sudo mkfs.xfs` with that device's path,
then run `lsblk` again to record its filesystem UUID. Instance store is ephemeral
and suited to this benchmark.

The playbook mounts the assigned filesystem at `/var/lib/lightfin`. For the
benchmark's larger default receive buffer, set `net.core.rmem_default = 268435456`
in `/etc/sysctl.d/91-lightfin-benchmark.conf` on each host and apply it with
`sudo sysctl -p /etc/sysctl.d/91-lightfin-benchmark.conf`.

## 4. Build the benchmark binaries

Follow the [deployment guide's build instructions](../../docs-site/src/content/docs/operations/deploy.md#build-and-deploy)
on a compatible Linux build host. On Amazon Linux 2023, install build tools with
`sudo dnf install git gcc protobuf-compiler`. Also build the load generator
from `lightfin_engine/`.

```sh
cargo build --locked --release -p lightfin-loadgen --bin lightfin-loadgen
```

Make `lightfin` and `lightfin-health` available to the Ansible control machine.
Copy `lightfin-loadgen` to the hosts that may drive the load. Give their private
IP addresses the trading grant in the common venue config for this benchmark.

## 5. Deploy with Ansible

Copy the [example inventory](../deploy/ansible/inventory.example.yml), enter
the three private IP addresses and the XFS filesystem UUIDs, and set
`ansible_user: ec2-user`. The control machine needs SSH access, for example
through a private route or a bastion. Set `lightfin_socket_buffer_bytes: 268435456`
under the voter group's variables to match the benchmark's UDP socket ceilings.
Keep the edited `venue.toml` next to the inventory.

From the repository root on the control machine, run the standard playbook.

```sh
ansible-playbook -i "$HOME/lightfin-deploy/inventory.yml" \
  --private-key "$HOME/.ssh/lightfin.pem" lightfin_engine/deploy/ansible/deploy.yml
```

The unit uses `--sync-level data` and the server defaults of `--flush-micros 200`
and `--max-batch 4096`. For the network-only comparison on a throwaway cluster,
use a systemd drop-in on each voter to change the unit's `ExecStart` sync level
to `page-cache`. Restart and [check cluster health](replication.md#check-cluster-health)
one voter at a time. Restore `data` for the durable comparison.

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
- **Report p50 and p99 with throughput.** Use the same in-flight depth, feed
  destinations, and WAL sync level when comparing host tuning. Run both feed
  receivers and check their event counts so the benchmark captures feed delivery
  as well as command commits.
- **`retransmitted prefixes` must be ~0.** Non-zero means the node's UDP ingress
  is dropping datagrams: lower `--in-flight`, or confirm the benchmark socket-buffer settings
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
