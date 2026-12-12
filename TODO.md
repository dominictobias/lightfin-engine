# TODO

- Add section about running `./lightfin_engine/crates/admin` with screenshots of the UI and what it can do (e.g. dashboard, approval workflow). Getting started e.g. creating first user and then adding more. And config e.g. how many approvals an action requires.
- Record median and mean send-to-commit latency for the three-node
  throughput benchmark configurations, including the tuned-host `page-cache`
  runs, so typical latency can be compared alongside throughput.
- Evaluate if it's worth doing a UDP raft connection i.e. how much of TCP do we have to re-implement, and would we get a noticeable TPS improvement.
