---
title: Deploy a three-node Lightfin cluster
description: Deploy and upgrade three Lightfin Raft voters with Ansible on Ubuntu.
---

Use Ansible to deploy Lightfin from a control machine over SSH. Each Ubuntu voter runs Lightfin directly under systemd on its own host. Install Ansible Core on the control machine. Each voter needs Python 3, SSH access, and an account that can use `sudo`. Ansible runs during deployments and upgrades. [Ansible installation guide](https://docs.ansible.com/projects/ansible/latest/installation_guide/intro_installation.html)

## Prepare the hosts and inventory

Provision three Ubuntu Server 26.04 LTS hosts with the same CPU architecture, stable private IPv4 addresses, and a prepared persistent SSD filesystem per voter. Use separate physical hosts, or separate availability zones if the cluster must survive the loss of a zone. Three voters require two for quorum. [Ubuntu 26.04 LTS release notes](https://documentation.ubuntu.com/release-notes/26.04/)

Allow TCP `7001` between voters for replication and UDP `9000` between voters and from trusted gateways and health clients. Use a private network that enforces source IP ownership. Expose the public API through the venue gateway.

On each host, use `lsblk -o NAME,SIZE,FSTYPE,UUID,MOUNTPOINTS` to identify the prepared WAL filesystem. The playbook mounts it at `/var/lib/lightfin` and verifies the filesystem UUID. Keep each voter ID paired with its own WAL storage across restarts and upgrades.

From the repository root on the control machine, copy the example inventory and venue config.

```bash
mkdir -p "$HOME/lightfin-deploy"
cp lightfin_engine/deploy/ansible/inventory.example.yml "$HOME/lightfin-deploy/inventory.yml"
cp lightfin_engine/config/venue.example.toml "$HOME/lightfin-deploy/venue.toml"
```

In `inventory.yml`, set the SSH username, the three voters' private IP addresses, and their WAL filesystem UUIDs. The inventory defaults to XFS. Set `lightfin_wal_fstype: ext4` for any voter with an ext4 filesystem. In `venue.toml`, set the venue identity, bootstrap markets, and trusted gateway grants. Use the same venue config across all voters and keep the venue identity and bootstrap market definitions consistent with the persisted history. [Example inventory](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/deploy/ansible/inventory.example.yml) · [Venue configuration example](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/config/venue.example.toml)

## Build and deploy

Build the engine and its read-only health probe from the revision you want to deploy. Use a build machine that matches the voters' Ubuntu release and CPU architecture. Install the build tools and a current Rust toolchain. [Rust installation guide](https://rust-lang.org/tools/install/)

```bash
sudo apt update
sudo apt install build-essential ca-certificates curl git protobuf-compiler
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
. "$HOME/.cargo/env"

cd lightfin_engine
cargo build --locked --release -p lightfin-server -p venue-rust-example \
  --bin lightfin --bin lightfin-health
```

Make both Linux binaries available to the Ansible control machine. The playbook looks in `lightfin_engine/target/release/` by default. To use another directory, set `lightfin_binary` and `lightfin_health_binary` to absolute paths on the control machine in the inventory.

From the repository root on the control machine, run the playbook. Add `--ask-become-pass` if the SSH account needs a sudo password.

```bash
ansible-playbook -i "$HOME/lightfin-deploy/inventory.yml" \
  lightfin_engine/deploy/ansible/deploy.yml
```

Ansible configures the WAL mount and Linux UDP socket buffer limits, installs the same build and venue config on all voters, and enables and starts `lightfin.service`. It waits for the voters to agree on a leader and catch up before reporting success. Configure your gateway with all three UDP command addresses so it can rediscover the leader.

The service uses `--sync-level data` for WAL durability. The server defaults for WAL batching and polling are `--flush-micros 200 --max-batch 4096 --spin-micros 1000`.

## Upgrade one voter at a time

Confirm that the two versions can replicate together and read the existing WAL and snapshots. Keep the previous binaries available. Use the same playbook and select exactly one voter by its inventory name. Start with a follower and let each invocation finish before running the next.

```bash
ansible-playbook -i "$HOME/lightfin-deploy/inventory.yml" \
  lightfin_engine/deploy/ansible/deploy.yml \
  --limit voter2 -e '{"lightfin_upgrade":true}'
```

The playbook checks the other two voters, replaces the selected voter's engine binary atomically, restarts the service, and verifies that all three agree on leadership and catch up. If it fails, stop the rollout and inspect the selected voter's journal. You can redeploy the previous build to that voter with the same command if it can read the WAL and snapshots written by the new build. Restarting the serving leader triggers an election and briefly pauses command processing.

## Inspect the service and cluster

On a voter, use the installed probe with each private UDP endpoint from your inventory. Expect `ready=true`, `poisoned=false`, the same term and nonzero `leader_id`, and exactly one `is_leader=true`.

```bash
lightfin-health 10.20.0.11:9000
sudo systemctl status lightfin.service
sudo journalctl -u lightfin.service -n 100 --no-pager
```

For systemd overrides, voter replacement, and failover behavior, see the [replication runbook](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#deployment-with-ansible). See [Lightfin Admin](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md) for monitoring and [recovery](../recovery/) for cluster-loss procedures.

## Benchmark on your deployment topology

Measure send-to-commit latency with `data` sync, your chosen checkpoint interval, and your actual book depth and feed consumers. The EC2 benchmarks ran inside one availability zone, so measure on your own placement if the voters span zones. [Performance guide](../performance/) · [EC2 benchmark walkthrough](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/ec2-cluster.md)

On the tested `c6id.2xlarge` topology, CPU isolation improved mean throughput by 17% and reduced loaded p99.9 latency by 16% in the `page-cache` trials with feeds disabled. The combined profile with ENA queue and IRQ tuning, kernel busy polling, and transparent huge pages increased single-command p99.9 latency by 31%. Follow the benchmark procedure to test CPU affinity on similar hardware. [CPU isolation experiment](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/performance-experiments.md#cpu-isolation-and-multishot-udp-receive)
