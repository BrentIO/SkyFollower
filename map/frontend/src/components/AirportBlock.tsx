import type { CSSProperties } from "react";
import type { AirportBlockData } from "../lib/aircraftDetail";

export const PILL = "rounded px-2 py-0.5 text-xs font-semibold";

export interface AirportBlockProps {
  airport: AirportBlockData;
  pillClass?: string;
  pillStyle?: CSSProperties;
  pillTitle?: string;
}

export function AirportBlock({ airport, pillClass = "", pillStyle, pillTitle }: AirportBlockProps) {
  return (
    <div>
      <div className="flex flex-wrap items-baseline gap-2">
        <span className={`${PILL} px-3 py-1 text-base ${pillClass}`} style={pillStyle} title={pillTitle}>
          {airport.icaoCode}
        </span>
        {airport.iataCode != null && (
          <span className="font-mono text-sm text-slate-700 dark:text-slate-300">{airport.iataCode}</span>
        )}
      </div>
      {airport.name != null && (
        <div className="mt-1 text-sm">
          {airport.name}
          {airport.phonic != null && <span className="italic"> "{airport.phonic}"</span>}
        </div>
      )}
      {airport.location != null && (
        <div className="text-sm text-slate-500 dark:text-slate-400">{airport.location}</div>
      )}
    </div>
  );
}
