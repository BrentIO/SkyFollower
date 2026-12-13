import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { MetarReport } from "../lib/metar";
import { FlightCategoryBadge, MetarSection, MetarUnavailableTag } from "./MetarSection";

const NOW = Date.UTC(2026, 10, 26, 18, 0, 0);
const report: MetarReport = {
  station_id: "KMCI",
  observed_at: NOW / 1000 - 12 * 60,
  flight_category: "IFR",
  raw: "KMCI 261748Z 06012KT 10SM",
  wind_dir_deg: 60,
  wind_speed_kt: 12,
};
const html = (metar: MetarReport) => renderToStaticMarkup(<MetarSection metar={metar} nowMs={NOW} />);

describe("MetarSection", () => {
  it("shows decoded rows, age and raw text", () => {
    const out = html(report);
    expect(out).toContain("12 min ago (17:48 UTC)");
    expect(out).toContain("060° at 12 kt");
    expect(out).not.toContain("Raw METAR");
    expect(out).toContain("KMCI 261748Z 06012KT 10SM");
  });

  it("omits rows for absent fields", () => {
    const out = html(report);
    expect(out).not.toContain("Visibility");
    expect(out).not.toContain("Altimeter");
  });

  it("has no standalone METAR heading or category badge of its own", () => {
    const out = html(report);
    expect(out).not.toMatch(/>METAR</);
    expect(out).not.toContain("IFR");
  });
});

describe("FlightCategoryBadge", () => {
  it("colours the badge by category", () => {
    const badge = (c: string | undefined) => renderToStaticMarkup(<FlightCategoryBadge category={c} />);
    expect(badge("IFR")).toMatch(/background-color:#dc2626[^>]*>IFR</);
    expect(badge(undefined)).toContain("Category Unknown");
  });
});

describe("MetarUnavailableTag", () => {
  it("renders the full wording as a black tag, not an info box", () => {
    const out = renderToStaticMarkup(<MetarUnavailableTag />);
    expect(out).toContain(">METAR Unavailable<");
    expect(out).toContain("bg-black");
    expect(out).not.toContain("<a ");
  });
});
