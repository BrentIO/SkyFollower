import { describe, expect, it } from "vitest";
import { flightCategoryStyle, formatReportTime, metarRows, type MetarReport } from "./metar";

const NOW = Date.UTC(2026, 10, 26, 18, 0, 0);

function station(overrides: Partial<MetarReport> = {}): MetarReport {
  return {
    station_id: "KMCI",
    observed_at: NOW / 1000 - 12 * 60,
    flight_category: "VFR",
    raw: "METAR KMCI",
    ...overrides,
  };
}

describe("flightCategoryStyle", () => {
  it.each([
    ["VFR", "#16a34a"],
    ["MVFR", "#2563eb"],
    ["IFR", "#dc2626"],
    ["LIFR", "#d946ef"],
  ])("colours %s", (category, color) => {
    expect(flightCategoryStyle(category).color).toBe(color);
  });

  it.each([undefined, "null", "SVFR", "toString", ""])("shows %s as gray Category Unknown", (category) => {
    expect(flightCategoryStyle(category)).toMatchObject({ label: "Category Unknown", color: "#9ca3af" });
  });

  it("keeps the station code readable on every badge colour", () => {
    expect(flightCategoryStyle(undefined).textColor).toBe("#111827");
    for (const category of ["VFR", "MVFR", "IFR", "LIFR"]) {
      expect(flightCategoryStyle(category).textColor).toBe("#ffffff");
    }
  });

  it("ranks worse conditions higher so they draw on top", () => {
    const ranks = [undefined, "VFR", "MVFR", "IFR", "LIFR"].map((c) => flightCategoryStyle(c).priority);
    expect(ranks).toEqual([...ranks].sort((a, b) => a - b));
    expect(new Set(ranks).size).toBe(5);
  });
});

describe("metarRows", () => {
  const rows = (overrides: Partial<MetarReport>) => Object.fromEntries(metarRows(station(overrides), NOW));

  it("formats every field in US aviation units", () => {
    expect(
      rows({
        wind_dir_deg: 60,
        wind_speed_kt: 12,
        wind_gust_kt: 20,
        visibility_sm: "10+",
        weather: "-RA BR",
        clouds: [{ cover: "FEW", base_ft: 7000 }, { cover: "BKN", base_ft: 15000 }],
        temperature_c: 24.4,
        dewpoint_c: -1,
        altimeter_inhg: 30,
      }),
    ).toEqual({
      Report: "12 min ago (17:48 UTC)",
      Wind: "060° at 12 kt, gusting 20 kt",
      Visibility: "10+ SM",
      Weather: "-RA BR",
      Clouds: "FEW 7,000 ft, BKN 15,000 ft",
      Temperature: "24.4 °C",
      "Dew point": "-1 °C",
      Altimeter: "30.00 inHg",
    });
  });

  it("leaves out everything the report does not carry", () => {
    expect(rows({})).toEqual({ Report: "12 min ago (17:48 UTC)" });
  });

  it("keeps zero values", () => {
    expect(rows({ temperature_c: 0, dewpoint_c: 0 })).toMatchObject({ Temperature: "0 °C", "Dew point": "0 °C" });
  });

  it("describes calm and variable wind", () => {
    expect(rows({ wind_dir_deg: 0, wind_speed_kt: 0 }).Wind).toBe("Calm");
    expect(rows({ wind_variable: true, wind_speed_kt: 3 }).Wind).toBe("Variable at 3 kt");
  });

  it("describes obscured and clear skies", () => {
    expect(rows({ clouds: [{ cover: "OVX", base_ft: 700 }] }).Clouds).toBe("Vertical visibility 700 ft");
    expect(rows({ sky_clear: "CLR" }).Clouds).toBe("Clear");
    expect(rows({ sky_clear: "CAVOK" }).Clouds).toBe("CAVOK");
  });

  it("never shows a negative age", () => {
    expect(formatReportTime(NOW / 1000 + 30, NOW)).toBe("0 min ago (18:00 UTC)");
  });
});
