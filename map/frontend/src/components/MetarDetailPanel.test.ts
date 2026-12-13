import { describe, expect, it } from "vitest";
// Same ?raw source-text convention as SettingsPanel.test.ts.
import aircraftSource from "./AircraftDetailPanel.tsx?raw";
import blockSource from "./AirportBlock.tsx?raw";
import panelSource from "./MetarDetailPanel.tsx?raw";
import { buildAirportBlock } from "../lib/aircraftDetail";
import { managementUiLookupUrl } from "../lib/managementUiLink";

describe("MetarDetailPanel", () => {
  it("sits exactly where the aircraft card does", () => {
    const shell = /className="(absolute top-4 left-4 [^"]+)"/;
    expect(panelSource.match(shell)?.[1]).toBe(aircraftSource.match(shell)?.[1]);
    expect(panelSource).toContain("zIndex: MAX_LABEL_Z_INDEX + 1");
  });

  it("shows the category as a tag beside the plain station code, not inside it or in a row", () => {
    expect(panelSource).toContain("categoryTag={category}");
    expect(panelSource).not.toContain("pillStyle");
    expect(panelSource).not.toContain("Flight Category");
    const tag = blockSource.indexOf("{categoryTag != null && (");
    expect(tag).toBeGreaterThan(blockSource.indexOf("{airport.iataCode != null"));
    expect(blockSource.slice(tag)).toContain("{categoryTag.label}");
    expect(blockSource).toContain('const plainCode = "text-2xl font-semibold');
    expect(blockSource).toContain("${LOOKUP_BUTTON} ${plainCode}");
  });

  it("leaves the route section pills on the unchanged pill path", () => {
    expect(aircraftSource).not.toContain("categoryTag");
    expect(blockSource).toContain("`${PILL} px-3 py-1 text-base ${pillClass}`");
  });

  it("renders outside text as text, never as HTML", () => {
    expect(panelSource).not.toContain("dangerouslySetInnerHTML");
  });

  it("has a close button", () => {
    expect(panelSource).toContain("onClick={onClose}");
    expect(panelSource).toContain('aria-label="Close"');
  });

  it("shares one airport block with the route section", () => {
    expect(panelSource).toContain("<AirportBlock");
    expect(aircraftSource).toContain("<AirportBlock");
    expect(blockSource).toContain('<div className="text-sm italic">"{airport.phonic}"</div>');
  });

  it("shows the spoken name with the airport name when the record has one", () => {
    const block = buildAirportBlock({ icao_code: "KOAK", iata_code: "OAK", name: "Oakland International Airport", phonic: "oak-land", city: "Oakland" });
    expect(block).toMatchObject({ icaoCode: "KOAK", iataCode: "OAK", name: "Oakland International Airport", phonic: "oak-land", location: "Oakland" });
  });

  it("omits the spoken name when absent and falls back to the bare station id", () => {
    const block = buildAirportBlock({ icao_code: "KXYZ" });
    expect(block).toMatchObject({ icaoCode: "KXYZ", iataCode: null, name: null, phonic: null, location: null });
  });

  it("makes the station code a lookup button only when a management UI URL is configured", () => {
    expect(panelSource).toContain("managementUiUrl: string | null");
    expect(panelSource).toContain("lookupManagementUiUrl={managementUiUrl}");
    expect(blockSource).toContain("lookupUrl != null ? (");
    expect(blockSource).toContain('window.open(lookupUrl, "_blank", "noopener,noreferrer")');
    expect(managementUiLookupUrl(null, "KFDY")).toBeNull();
  });

  it("opens the encoded lookup URL for the station id, including the bare-id fallback", () => {
    const block = buildAirportBlock({ icao_code: "KFDY" })!;
    expect(managementUiLookupUrl("https://mgmt.example:18443/", block.icaoCode)).toBe("https://mgmt.example:18443/lookup?search=KFDY");
    expect(managementUiLookupUrl("https://mgmt.example", "K/D Y")).toBe("https://mgmt.example/lookup?search=K%2FD%20Y");
  });
});
