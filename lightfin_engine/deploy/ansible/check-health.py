#!/usr/bin/env python3
import argparse
import subprocess
import time


def probe(address):
    result = subprocess.run(
        ["/usr/local/bin/lightfin-health", f"{address}:9000"],
        capture_output=True,
        text=True,
        check=True,
        timeout=3,
    )
    line = result.stdout.strip()
    return line, dict(field.split("=", 1) for field in line.split()[1:])


def quorum(voters):
    lines, status = zip(*(probe(address) for address in voters.values()))
    term = int(status[0]["term"])
    leader = int(status[0]["leader_id"])
    if term == 0 or leader not in (1, 2, 3):
        raise ValueError("The voters have no serving leader.")
    for voter_id, health in zip(voters, status):
        if (
            health["ready"] != "true"
            or health["poisoned"] != "false"
            or int(health["term"]) != term
            or int(health["leader_id"]) != leader
            or (health["is_leader"] == "true") != (voter_id == leader)
        ):
            raise ValueError("Voters disagree or are unhealthy.\n" + "\n".join(lines))
    return (term, leader), dict(zip(voters, status)), lines


def wait_for_health(voters):
    deadline = time.monotonic() + 90
    while True:
        try:
            election, status, _ = quorum(voters)
            leader = election[1]
            sample = (
                int(status[leader]["committed_through"])
                if leader in status
                else max(int(health["committed_through"]) for health in status.values())
            )
            current_election, status, lines = quorum(voters)
            if election != current_election or any(
                min(int(health["applied_through"]), int(health["committed_through"])) < sample
                for health in status.values()
            ):
                raise ValueError(
                    f"Waiting for stable leadership and catch-up to {sample}.\n"
                    + "\n".join(lines)
                )
            print("\n".join(lines))
            return
        except (KeyError, ValueError, subprocess.SubprocessError) as error:
            if time.monotonic() >= deadline:
                raise SystemExit(f"Lightfin health check failed. {error}") from error
            time.sleep(1)


def main():
    parser = argparse.ArgumentParser(description="Check voter agreement and replication progress.")
    parser.add_argument("--exclude-id", type=int, choices=[1, 2, 3])
    parser.add_argument("addresses", nargs=3)
    args = parser.parse_args()
    voters = {
        voter_id: address
        for voter_id, address in enumerate(args.addresses, 1)
        if voter_id != args.exclude_id
    }
    wait_for_health(voters)


if __name__ == "__main__":
    main()
