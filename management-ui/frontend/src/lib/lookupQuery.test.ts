import { describe, expect, it } from "vitest";
import { queryFromParam, sanitizeQuery } from "./lookupQuery";

const paramOf = (url: string) => new URL(url, "https://host").searchParams.get("search");

describe("queryFromParam", () => {
  it("returns null with no parameter", () => {
    expect(queryFromParam(paramOf("/lookup"))).toBeNull();
  });

  it("returns null for an empty value", () => {
    expect(queryFromParam(paramOf("/lookup?search="))).toBeNull();
  });

  it("returns null when only disallowed characters remain", () => {
    expect(queryFromParam(paramOf("/lookup?search=%21%40%23"))).toBeNull();
  });

  it("populates a plain value", () => {
    expect(queryFromParam(paramOf("/lookup?search=fdy"))).toBe("fdy");
  });

  it("decodes a percent-encoded space", () => {
    expect(queryFromParam(paramOf("/lookup?search=ICAO%20hex"))).toBe("ICAO hex");
  });

  it("strips disallowed characters as typing does", () => {
    expect(queryFromParam(paramOf("/lookup?search=A%3Cb%3E-1"))).toBe("Ab-1");
  });
});

describe("hyphenated registration round trip", () => {
  it("keeps the hyphen when literal or percent-encoded", () => {
    expect(queryFromParam(paramOf("/lookup?search=VQ-BLW"))).toBe("VQ-BLW");
    expect(queryFromParam(paramOf("/lookup?search=VQ%2DBLW"))).toBe("VQ-BLW");
    expect(sanitizeQuery("VQ-BLW")).toBe("VQ-BLW");
  });

  it("writes back to the URL and decodes to the same value", () => {
    const written = new URLSearchParams({ search: "VQ-BLW" }).toString();
    expect(written).toBe("search=VQ-BLW");
    expect(queryFromParam(paramOf(`/lookup?${written}`))).toBe("VQ-BLW");
  });
});
