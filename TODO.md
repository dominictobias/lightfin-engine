# TODO

- Add an admin getting started guide to `docs-site/` with screenshots. Cover
  starting the dashboard, retrieving the one-time code from
  `state_dir/setup-code`, creating the first administrator, inviting operators,
  and configuring approvals. Use the
  [admin runbook](lightfin_engine/docs/admin-dashboard.md#get-started-with-the-first-administrator)
  as the source for setup steps.
- Record median and mean send-to-commit latency for the three-node
  throughput benchmark configurations, including the tuned-host `page-cache`
  runs, so typical latency can be compared alongside throughput.
- Evaluate if it's worth doing a UDP raft connection i.e. how much of TCP do we have to re-implement, and would we get a noticeable TPS improvement.
