import { describe, expect, it } from "vitest";
import { COUNTRY_OPTIONS, countryName } from "./countries";

describe("countries", () => {
  it("lists unique upper-case two-letter codes", () => {
    const codes = COUNTRY_OPTIONS.map((c) => c.code);
    expect(new Set(codes).size).toBe(codes.length);
    expect(codes.every((c) => /^[A-Z]{2}$/.test(c))).toBe(true);
    expect(codes).toContain("US");
    expect(codes).toContain("GB");
  });

  it("resolves a display name", () => {
    expect(countryName("US")).toMatch(/United States/);
  });
});
