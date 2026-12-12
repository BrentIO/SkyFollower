import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { MetarReport } from "../lib/metar";
import { MetarSection } from "./MetarSection";

const NOW = Date.UTC(2026, 10, 26, 18, 0, 0);
const report: MetarReport = {
  station_id: "KMCI",
  observed_at: NOW / 1000 - 12 * 60,
  flight_category: "IFR",
  raw: "KMCI 261748Z 06012KT 10SM",
  wind_dir_deg: 60,
  wind_speed_kt: 12,
};
const html = (metar?: MetarReport) => renderToStaticMarkup(<MetarSection metar={metar} nowMs={NOW} />);

describe("MetarSection", () => {
  it("shows an info box when there is no report", () => {
    const out = html(undefined);
    expect(out).toContain("METAR unavailable");
    expect(out).not.toContain("Raw METAR");
  });

  it("shows decoded rows, age and raw text", () => {
    const out = html(report);
    expect(out).toContain("12 min ago (17:48 UTC)");
    expect(out).toContain("060° at 12 kt");
    expect(out).toContain("Raw METAR");
    expect(out).toContain("KMCI 261748Z 06012KT 10SM");
  });

  it("omits rows for absent fields", () => {
    const out = html(report);
    expect(out).not.toContain("Visibility");
    expect(out).not.toContain("Altimeter");
  });

  it("colours the category badge", () => {
    expect(html(report)).toMatch(/background-color:#dc2626[^>]*>IFR</);
    expect(html({ ...report, flight_category: undefined })).toContain("Unknown");
  });
});
