const badgeTones = {
  good: "bg-positive-surface text-positive",
  warn: "bg-warning-surface text-warning",
  muted: "bg-neutral-surface text-muted",
};

export function Badge({
  label,
  tone,
}: {
  label: string;
  tone: keyof typeof badgeTones;
}) {
  return (
    <span
      className={`inline-block rounded-[0.3rem] px-[0.55rem] py-[0.15rem] text-sm/normal whitespace-nowrap first-letter:uppercase ${badgeTones[tone]}`}
    >
      {label}
    </span>
  );
}
