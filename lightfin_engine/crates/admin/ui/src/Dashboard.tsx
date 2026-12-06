import { Badge } from "./components/Badge";
import { ClusterStatus } from "./components/ClusterStatus";
import { Markets } from "./components/Markets";
import { RaftVoters } from "./components/RaftVoters";
import { Recovery } from "./components/Recovery";
import { VenueProjections } from "./components/VenueProjections";
import { useStatus } from "./hooks/useStatus";
import { formatAge } from "./utils/format";

export function Dashboard() {
  const { status, connection, sampleAge } = useStatus();
  const sample = status?.sample;
  const sampledNow = sample ? sample.sampled_at_ms + sampleAge : 0;
  const stale = status !== undefined && sampleAge >= status.stale_after_ms;
  let freshness = "Current sample";
  if (connection === "offline")
    freshness = stale ? "Disconnected · stale" : "Disconnected";
  else if (stale) freshness = "Stale";
  else if (connection === "starting") freshness = "Waiting for sample";

  return (
    <main className="mx-auto max-w-312 p-[clamp(1rem,4.5vw,3.75rem)]">
      <header className="flex flex-wrap items-center justify-between gap-x-6 gap-y-3 border-b border-line pb-6">
        <h1 className="text-[clamp(1.75rem,4vw,2.25rem)] leading-[1.2] font-bold tracking-[-0.04em]">
          Lightfin Admin
        </h1>
        <div className="flex flex-wrap items-center gap-2.5 text-muted">
          {sample && <span>Sample {formatAge(sampleAge)} ago</span>}
          <Badge
            label={freshness}
            tone={
              connection === "offline" || stale
                ? "warn"
                : sample
                  ? "good"
                  : "muted"
            }
          />
        </div>
      </header>
      {sample && status ? (
        <>
          <ClusterStatus sample={sample} sampledNow={sampledNow} />
          <VenueProjections
            projections={sample.projections}
            sampledNow={sampledNow}
            staleAfter={status.stale_after_ms}
            commit={sample.committed_through}
          />
          <RaftVoters voters={sample.voters} leaderId={sample.leader_id} />
        </>
      ) : (
        <p className="mt-4 text-muted" role="status">
          {connection === "offline"
            ? "The operator API is unavailable. Retrying automatically."
            : "Waiting for the first collector sample."}
        </p>
      )}
      <Markets />
      <Recovery />
    </main>
  );
}
