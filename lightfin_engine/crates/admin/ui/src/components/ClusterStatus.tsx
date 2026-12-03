import type { Sample } from "../status";
import { formatAge, formatCount } from "../utils/format";

export function ClusterStatus({
  sample,
  sampledNow,
}: {
  sample: Sample;
  sampledNow: number;
}) {
  return (
    <section aria-labelledby="cluster-heading" className="mt-8">
      <h2 id="cluster-heading" className="mb-3 text-lg/normal font-[620]">
        Cluster status
      </h2>
      <dl className="grid grid-cols-[repeat(auto-fit,minmax(min(100%,14rem),1fr))] gap-3">
        <SummaryMetric
          label="Leader"
          value={
            sample.leader_id === null ? "Unconfirmed" : `Voter ${sample.leader_id}`
          }
        />
        <SummaryMetric
          label="Raft term"
          value={formatCount(sample.term)}
          numeric
        />
        <SummaryMetric
          label="Observed committed WAL"
          value={formatCount(sample.committed_through)}
          numeric
        />
        <SummaryMetric
          label="Latest checkpoint"
          value={formatCount(sample.checkpoint?.sequence ?? null)}
          numeric
          note={
            sample.checkpoint
              ? `Published ${formatAge(sampledNow - sample.checkpoint.published_at_ms)} ago`
              : undefined
          }
        />
      </dl>
    </section>
  );
}

function SummaryMetric({
  label,
  value,
  numeric = false,
  note,
}: {
  label: string;
  value: string;
  numeric?: boolean;
  note?: string;
}) {
  return (
    <div className="rounded-[0.6rem] border border-line bg-panel px-[1.125rem] py-4">
      <dt className="text-sm/normal text-muted">{label}</dt>
      <dd
        className={`mt-2 text-[clamp(1.125rem,2vw,1.5rem)] leading-tight wrap-anywhere ${numeric ? "font-mono tabular-nums" : ""}`}
      >
        {value}
      </dd>
      {note && <dd className="mt-2.5 text-sm/tight text-muted">{note}</dd>}
    </div>
  );
}
