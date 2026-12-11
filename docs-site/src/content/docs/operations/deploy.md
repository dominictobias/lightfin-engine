---
title: Deploy a three-node Lightfin cluster
description: Install and operate three Lightfin Raft voters on Ubuntu with systemd.
---

Run one Lightfin Raft voter per Linux host and manage it with systemd. The shipped units start at boot, require the voter’s write-ahead log (WAL) filesystem to be mounted, and restart the process after an unexpected exit. Operators can use `systemctl` for service control and `journalctl` for logs. systemd is standard on Ubuntu, Debian, and Red Hat Enterprise Linux. [Ubuntu systemd overview](https://ubuntu.com/os/docs/latest/explanation/system-management/system-services/systemd-overview/) · [Debian system startup](https://www.debian.org/doc/manuals/debian-faq/customizing.en.html) · [RHEL systemd unit files](https://docs.redhat.com/en/documentation/red_hat_enterprise_linux/9/html/using_systemd_unit_files_to_customize_and_optimize_your_system/assembly_working-with-systemd-unit-files_working-with-systemd)

Three voters require two for quorum. Run each voter on a different physical server so the cluster can elect a leader and resume trading if one server fails. If the cluster must survive the loss of an entire cloud availability zone, put one voter in each of three zones.

Use Ubuntu 24.04 LTS for the commands below. For a local run on macOS or Linux, follow the [quickstart](../../guides/quickstart/).

## Prepare three Linux hosts

Provision three hosts with the same CPU architecture, a persistent WAL volume per host, and stable private IPv4 addresses. Assign voter IDs `1`, `2`, and `3` and keep each ID paired with its own WAL storage. Allow TCP `7001` between voters for replication and UDP `9000` between voters and from trusted gateways and health clients. Use a private network that enforces source IP ownership. Expose your public API through the venue gateway.

On each host, check that systemd is PID 1.

```bash
ps -p 1 -o comm=
systemctl --version
```

Ubuntu Server comes with systemd. If you are provisioning a minimal Ubuntu host that lacks it and is intended to boot with systemd, install the packages, reboot, and repeat the check. For a container or a Linux distribution that uses another init system, provision an Ubuntu VM for this guide. [Ubuntu systemd-sysv package](https://packages.ubuntu.com/en/noble/systemd-sysv)

```bash
sudo apt update
sudo apt install systemd systemd-sysv
sudo reboot
```

## Mount each voter’s WAL storage

On each voter, identify its prepared ext4 WAL filesystem, create the mount point, and edit `/etc/fstab`.

```bash
lsblk -o NAME,SIZE,FSTYPE,UUID,MOUNTPOINTS
sudo mkdir -p /var/lib/lightfin
sudoedit /etc/fstab
```

Add this entry with that host’s filesystem UUID.

```text
UUID=<wal-filesystem-uuid> /var/lib/lightfin ext4 defaults 0 2
```

Apply and check the mount on each voter. Both the installer and the service require `/var/lib/lightfin` to be a mount point.

```bash
sudo systemctl daemon-reload
sudo mount /var/lib/lightfin
mountpoint /var/lib/lightfin
```

## Build and configure one deployment bundle

On an Ubuntu build host that matches the voters, install the build tools and a current Rust toolchain. Check out the Lightfin revision you plan to deploy, then build the server and its read-only health probe. [Rust installation guide](https://rust-lang.org/tools/install/)

```bash
sudo apt update
sudo apt install build-essential ca-certificates curl git protobuf-compiler
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
. "$HOME/.cargo/env"

git clone https://github.com/dominictobias/lightfin-engine.git
cd lightfin-engine
# Check out the release or commit you plan to deploy here.
cd lightfin_engine
cargo build --locked --release -p lightfin-server -p venue-rust-example \
  --bin lightfin --bin lightfin-health

stage="$HOME/lightfin-deploy"
mkdir -p "$stage/deploy/systemd"
cp target/release/lightfin target/release/lightfin-health "$stage/"
cp deploy/install-systemd.sh "$stage/deploy/"
cp deploy/systemd/lightfin-node[123].service "$stage/deploy/systemd/"
cp config/venue.example.toml "$stage/venue.toml"
```

Edit `~/lightfin-deploy/venue.toml` to set the venue identity, bootstrap markets, and trusted gateway grants. Replace the example loopback grants with your gateway source IPs and the permissions each gateway needs. Install an identical config on all voters. Lightfin binds its persisted history to the venue identity and bootstrap market definitions. Use sequenced commands where supported for market lifecycle changes. [Venue configuration example](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/config/venue.example.toml)

Create `~/lightfin-deploy/cluster.env` with the three private IPv4 addresses. Replace these examples with your own addresses before packaging.

```bash
cat > "$HOME/lightfin-deploy/cluster.env" <<'CLUSTER'
LIGHTFIN_NODE_1_IP=10.20.0.11
LIGHTFIN_NODE_2_IP=10.20.0.12
LIGHTFIN_NODE_3_IP=10.20.0.13
CLUSTER

tar -C "$HOME/lightfin-deploy" -czf "$HOME/lightfin-deploy.tar.gz" .
```

## Install and start each voter

Copy the archive to the home directory on each voter. For Linux hosts reachable over SSH, run this from the build host and substitute your SSH username for `ubuntu`. If you built on a voter, it already has the archive, so omit its address from the loop.

```bash
. "$HOME/lightfin-deploy/cluster.env"
for ip in "$LIGHTFIN_NODE_1_IP" "$LIGHTFIN_NODE_2_IP" "$LIGHTFIN_NODE_3_IP"; do
  scp "$HOME/lightfin-deploy.tar.gz" "ubuntu@$ip:lightfin-deploy.tar.gz"
done
```

On each voter, unpack the bundle and run the installer. Use `1` on voter 1, `2` on voter 2, and `3` on voter 3.

```bash
mkdir -p "$HOME/lightfin-deploy"
tar -xzf "$HOME/lightfin-deploy.tar.gz" -C "$HOME/lightfin-deploy"
cd "$HOME/lightfin-deploy"
sudo bash ./deploy/install-systemd.sh voter 1 ./lightfin ./venue.toml ./cluster.env
```

The installer checks the mount, creates the `lightfin` service account, stages the configuration under `/etc/lightfin`, verifies the unit, and enables and starts `lightfin.service`. The unit uses `--sync-level data` for WAL durability. Raft elects a leader once two voters can communicate. Configure your gateway with all three UDP command addresses so it can rediscover the leader.

## Verify quorum and operate the service

From the unpacked bundle on a voter or another compatible Linux host with UDP access to all three voters, run the health probe.

```bash
cd "$HOME/lightfin-deploy"
. ./cluster.env
for ip in "$LIGHTFIN_NODE_1_IP" "$LIGHTFIN_NODE_2_IP" "$LIGHTFIN_NODE_3_IP"; do
  ./lightfin-health "$ip:9000"
done
```

Expect three responses with `ready=true`, `poisoned=false`, and the same term and nonzero `leader_id`. Exactly one voter should report `is_leader=true`, and its ID should match `leader_id`. To verify catch-up while writes continue, sample the leader’s `committed_through` and check that all three voters reach that sequence in both `committed_through` and `applied_through`. Resample if the leader or term changes.

Use these commands on the voter you are inspecting.

```bash
sudo systemctl status lightfin.service
sudo journalctl -u lightfin.service -n 100 --no-pager
sudo journalctl -u lightfin.service -f
```

If the unit hits its restart limit, use the journal to diagnose the cause. Once it’s fixed, clear the limit and start the service.

```bash
sudo systemctl reset-failed lightfin.service
sudo systemctl start lightfin.service
```

For planned restarts, run `sudo systemctl restart lightfin.service` on one voter at a time, starting with a follower. Repeat the cluster health and catch-up checks before touching the next voter. To rehearse failover before sending production traffic, stop the leader with `sudo systemctl stop lightfin.service` and check that the other two report a new leader. Start the stopped voter and verify it catches up.

For systemd overrides and version-compatible upgrades, follow the [replication runbook](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#deployment-with-systemd). See the [EC2 walkthrough](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/ec2-cluster.md) for feed destinations, [Lightfin Admin](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md) for monitoring, and [recovery](../recovery/) for cluster-loss procedures.
