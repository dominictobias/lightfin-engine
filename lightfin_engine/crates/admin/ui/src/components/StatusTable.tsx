import type { ReactNode } from "react";

export function StatusTable({
  headingId,
  columns,
  children,
}: {
  headingId: string;
  columns: string[];
  children: ReactNode;
}) {
  return (
    <div className="overflow-x-auto rounded-[0.6rem] border border-line bg-panel">
      <table
        aria-labelledby={headingId}
        className="w-full border-collapse text-left [&_:is(th,td)]:px-4.5 [&_:is(th,td)]:py-[0.8rem] [@media(max-width:35rem)]:[&_:is(th,td)]:px-3"
      >
        <thead className="border-b border-line bg-panel-heading text-sm/normal whitespace-nowrap text-muted">
          <tr>
            {columns.map((column) => (
              <th key={column} scope="col" className="font-[550]">
                {column}
              </th>
            ))}
          </tr>
        </thead>
        <tbody className="divide-y divide-line [&_td]:whitespace-nowrap [&_th]:min-w-36 [&_th]:font-[550] [&_th]:wrap-anywhere">
          {children}
        </tbody>
      </table>
    </div>
  );
}
