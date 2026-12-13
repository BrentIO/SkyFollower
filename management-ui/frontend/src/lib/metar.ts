export interface MetarCloud {
  cover: string;
  base_ft?: number | null;
}

export interface MetarReport {
  station_id: string;
  /** Epoch seconds. */
  observed_at: number;
  flight_category?: string;
  raw: string;
  wind_variable?: boolean;
  wind_dir_deg?: number;
  wind_speed_kt?: number;
  wind_gust_kt?: number;
  visibility_sm?: string;
  weather?: string;
  clouds?: MetarCloud[];
  sky_clear?: string;
  temperature_c?: number;
  dewpoint_c?: number;
  altimeter_inhg?: number;
}

export interface FlightCategoryStyle {
  label: string;
  color: string;
  /** Readable on a `color` background. */
  textColor: string;
  /** Higher draws on top: worse conditions win an overlap. */
  priority: number;
}

const UNKNOWN_CATEGORY: FlightCategoryStyle = { label: "Category Unknown", color: "#9ca3af", textColor: "#111827", priority: 0 };

const CATEGORIES: Record<string, FlightCategoryStyle> = {
  VFR: { label: "VFR", color: "#16a34a", textColor: "#ffffff", priority: 1 },
  MVFR: { label: "Marginal VFR", color: "#2563eb", textColor: "#ffffff", priority: 2 },
  IFR: { label: "IFR", color: "#dc2626", textColor: "#ffffff", priority: 3 },
  LIFR: { label: "Low IFR", color: "#d946ef", textColor: "#ffffff", priority: 4 },
};

export function flightCategoryStyle(category: string | undefined): FlightCategoryStyle {
  return (category !== undefined && Object.hasOwn(CATEGORIES, category) && CATEGORIES[category]) || UNKNOWN_CATEGORY;
}

function formatWind(s: MetarReport): string | null {
  const speed = s.wind_speed_kt;
  if (speed === undefined) return null;
  const gust = s.wind_gust_kt === undefined ? "" : `, gusting ${s.wind_gust_kt} kt`;
  if (s.wind_variable) return `Variable at ${speed} kt${gust}`;
  if (speed === 0 && s.wind_gust_kt === undefined) return "Calm";
  if (s.wind_dir_deg === undefined) return `${speed} kt${gust}`;
  return `${String(s.wind_dir_deg).padStart(3, "0")}° at ${speed} kt${gust}`;
}

const SKY_CLEAR_TEXT: Record<string, string> = { CLR: "Clear", SKC: "Clear", CAVOK: "CAVOK" };

function formatClouds(s: MetarReport): string | null {
  if (!s.clouds?.length) return (s.sky_clear && SKY_CLEAR_TEXT[s.sky_clear]) || null;
  return s.clouds
    .map((c) => {
      // OVX: the sky is obscured and the base is a vertical visibility.
      const cover = c.cover === "OVX" ? "Vertical visibility" : c.cover;
      return c.base_ft === undefined || c.base_ft === null ? cover : `${cover} ${c.base_ft.toLocaleString("en-US")} ft`;
    })
    .join(", ");
}

export function formatReportTime(observedAt: number, nowMs: number): string {
  const minutes = Math.max(0, Math.floor((nowMs / 1000 - observedAt) / 60));
  const utc = new Date(observedAt * 1000).toISOString().slice(11, 16);
  return `${minutes} min ago (${utc} UTC)`;
}

/** The labelled rows, omitting anything the report doesn't carry. */
export function metarRows(s: MetarReport, nowMs: number): [string, string][] {
  const rows: [string, string | null | undefined][] = [
    ["Report", formatReportTime(s.observed_at, nowMs)],
    ["Wind", formatWind(s)],
    ["Visibility", s.visibility_sm === undefined ? null : `${s.visibility_sm} SM`],
    ["Weather", s.weather],
    ["Clouds", formatClouds(s)],
    ["Temperature", s.temperature_c === undefined ? null : `${s.temperature_c} °C`],
    ["Dew point", s.dewpoint_c === undefined ? null : `${s.dewpoint_c} °C`],
    ["Altimeter", s.altimeter_inhg === undefined ? null : `${s.altimeter_inhg.toFixed(2)} inHg`],
  ];
  return rows.filter((row): row is [string, string] => !!row[1]);
}
