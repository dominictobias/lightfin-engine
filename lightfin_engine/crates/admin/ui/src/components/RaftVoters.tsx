import type { Counter, Voter } from "../status";
import { formatCount } from "../utils/format";
import { Badge } from "./Badge";
import { StatusTable } from "./StatusTable";

export function RaftVoters({
  voters,
  leaderId,
}: {
  voters: Voter[];
  leaderId: Counter;
}) {
  return (
    <section aria-labelledby="voters-heading" className="mt-8">
      <h2 id="voters-heading" className="mb-3 text-lg/normal font-[620]">
        Raft voters
      </h2>
      <StatusTable
        headingId="voters-heading"
        columns={["Voter", "Health", "Raft term", "Committed WAL"]}
      >
        {voters.map((voter) => (
          <tr key={voter.id}>
            <th scope="row">
              Voter {voter.id}
              {voter.id === leaderId && (
                <span className="ml-2.5 text-sm/normal text-positive">
                  Leader
                </span>
              )}
            </th>
            <td>
              <Badge
                label={voter.health}
                tone={voter.health === "ready" ? "good" : "warn"}
              />
            </td>
            <td className="font-mono tabular-nums">{formatCount(voter.term)}</td>
            <td className="font-mono tabular-nums">
              {formatCount(voter.committed_through)}
            </td>
          </tr>
        ))}
      </StatusTable>
    </section>
  );
}
