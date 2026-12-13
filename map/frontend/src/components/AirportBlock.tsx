import type { CSSProperties } from "react";
import type { AirportBlockData } from "../lib/aircraftDetail";
import { managementUiLookupUrl } from "../lib/managementUiLink";

export const PILL = "rounded px-2 py-0.5 text-xs font-semibold";

export const LOOKUP_BUTTON = "m-0 cursor-pointer border-0 bg-transparent p-0 text-left font-[inherit] text-[length:inherit] leading-[inherit] text-inherit";

export interface AirportBlockProps {
  airport: AirportBlockData;
  pillClass?: string;
  pillStyle?: CSSProperties;
  pillTitle?: string;
  lookupManagementUiUrl?: string | null;
  categoryTag?: { label: string; color: string; textColor: string };
}

export function AirportBlock({ airport, pillClass = "", pillStyle, pillTitle, lookupManagementUiUrl = null, categoryTag }: AirportBlockProps) {
  const lookupUrl = managementUiLookupUrl(lookupManagementUiUrl, airport.icaoCode);
  const pillClassName = `${PILL} px-3 py-1 text-base ${pillClass}`;
  const plainCode = "text-2xl font-semibold text-slate-900 dark:text-slate-100";
  return (
    <div>
      <div className="flex flex-wrap items-baseline gap-2">
        {categoryTag != null ? (
          lookupUrl != null ? (
            <button
              type="button"
              className={`${LOOKUP_BUTTON} ${plainCode}`}
              onClick={() => window.open(lookupUrl, "_blank", "noopener,noreferrer")}
            >
              {airport.icaoCode}
            </button>
          ) : (
            <span className={plainCode}>{airport.icaoCode}</span>
          )
        ) : lookupUrl != null ? (
          <button
            type="button"
            className={`${pillClassName} cursor-pointer`}
            style={pillStyle}
            title={pillTitle}
            onClick={() => window.open(lookupUrl, "_blank", "noopener,noreferrer")}
          >
            {airport.icaoCode}
          </button>
        ) : (
          <span className={pillClassName} style={pillStyle} title={pillTitle}>
            {airport.icaoCode}
          </span>
        )}
        {airport.iataCode != null && (
          <span className="font-mono text-sm text-slate-700 dark:text-slate-300">{airport.iataCode}</span>
        )}
        {categoryTag != null && (
          <span className={PILL} style={{ backgroundColor: categoryTag.color, color: categoryTag.textColor }}>
            {categoryTag.label}
          </span>
        )}
      </div>
      {airport.name != null && <div className="mt-1 text-sm">{airport.name}</div>}
      {airport.phonic != null && <div className="text-sm italic">"{airport.phonic}"</div>}
      {airport.location != null && (
        <div className="text-sm text-slate-500 dark:text-slate-400">{airport.location}</div>
      )}
    </div>
  );
}
