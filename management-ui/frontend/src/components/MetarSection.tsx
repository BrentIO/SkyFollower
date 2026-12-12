import { flightCategoryStyle, metarRows, type MetarReport } from "../lib/metar";

export function MetarSection({ metar, nowMs }: { metar?: MetarReport; nowMs: number }) {
  if (!metar) {
    return (
      <div className="rounded border border-slate-200 bg-slate-50 px-3 py-2 text-sm text-slate-600 dark:border-slate-700 dark:bg-slate-800 dark:text-slate-300">
        METAR unavailable
      </div>
    );
  }

  const category = flightCategoryStyle(metar.flight_category);
  return (
    <div className="flex flex-col gap-2">
      <div className="flex items-center gap-2">
        <span className="text-sm font-semibold text-slate-500 dark:text-slate-400">METAR</span>
        <span
          className="rounded px-2 py-0.5 text-xs font-semibold"
          style={{ backgroundColor: category.color, color: category.textColor }}
        >
          {category.label}
        </span>
      </div>
      <dl className="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm">
        {metarRows(metar, nowMs).map(([label, value]) => (
          <div key={label} className="contents">
            <dt className="text-slate-500 dark:text-slate-400">{label}</dt>
            <dd className="text-slate-900 dark:text-slate-100">{value}</dd>
          </div>
        ))}
      </dl>
      <div>
        <div className="text-sm font-semibold text-slate-500 dark:text-slate-400">Raw METAR</div>
        <pre className="whitespace-pre-wrap break-words font-mono text-sm text-slate-700 dark:text-slate-300">{metar.raw}</pre>
      </div>
    </div>
  );
}
