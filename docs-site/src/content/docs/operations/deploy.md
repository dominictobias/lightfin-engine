---
title: Deploy Lightfin
description: Go from a standalone process to three systemd-managed Raft voters.
---

Start with [the local quickstart](../../guides/quickstart/) to verify the command and feed path. For a service that can keep trading through one voter failure, run three Raft voters with persistent storage on separate failure domains.

## Configure the venue

Start with [the example venue TOML](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/config/venue.example.toml). Set your venue identity, bootstrap markets, and trusted gateway grants. Apply the same config on all voters, and keep the UDP command plane on a private network that enforces source IP ownership. Expose your public API through the venue gateway.

The engine binds its persisted history to the venue identity and bootstrap market definitions. A changed identity or bootstrap definition requires a new history. Use sequenced commands where supported for market lifecycle changes.

## Install on each voter

1. Assign each machine a unique voter ID (1, 2, or 3) and private IPv4 address. Configure TCP `7001` between voters for replication and UDP `9000` for voter, trusted gateway, and health traffic.
2. Mount the voter’s persistent WAL filesystem at `/var/lib/lightfin`. Preserve it across restarts. Create `cluster.env` with `LIGHTFIN_NODE_1_IP`, `LIGHTFIN_NODE_2_IP`, and `LIGHTFIN_NODE_3_IP` and distribute the same file to the voters.
3. On a compatible Linux build host with Rust and `protoc`, build the server from `lightfin_engine/`.

   ```bash
   cargo build --locked --release -p lightfin-server
   ```

4. Stage the `lightfin` binary, `venue.toml`, `cluster.env`, and the repository's deployment files on each host. Run the existing installer from `lightfin_engine/`, substituting the host's ID.

   ```bash
   sudo ./deploy/install-systemd.sh voter 1 ./lightfin ./venue.toml ./cluster.env
   ```

The installer checks the WAL mount, stages the configuration, and enables `lightfin.service`. The unit uses `data` sync and the cluster elects a leader once it has quorum. Give your gateway all three command addresses to support leader rediscovery. For override paths, health checks, and upgrades, use the [systemd runbook](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/replication.md#deployment-with-systemd).

## Check the cluster

Use the `lightfin-health` example from a machine that can reach all three command endpoints. A healthy cluster reports `ready=true` and `poisoned=false` on each voter, agreement on term and leader ID, and exactly one `is_leader=true`. The runbook gives a catch-up check using applied and committed WAL sequences.

For feed destinations, monitoring, and cluster-loss procedures, see the [EC2 deployment walkthrough](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/ec2-cluster.md), [Lightfin Admin](https://github.com/dominictobias/lightfin-engine/blob/main/lightfin_engine/docs/admin-dashboard.md), and [recovery](../recovery/).
