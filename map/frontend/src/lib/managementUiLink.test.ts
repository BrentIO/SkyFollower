import { describe, expect, it } from "vitest";
import { managementUiLookupUrl } from "./managementUiLink";

describe("managementUiLookupUrl", () => {
  it("returns null when no management UI is configured", () => {
    expect(managementUiLookupUrl(null, "DAL2")).toBeNull();
    expect(managementUiLookupUrl("", "DAL2")).toBeNull();
  });

  it("builds the lookup deep link", () => {
    expect(managementUiLookupUrl("https://10.0.0.5:18443", "DAL2")).toBe("https://10.0.0.5:18443/lookup?search=DAL2");
  });

  it("encodes hyphens, spaces and reserved characters", () => {
    expect(managementUiLookupUrl("https://m", "N-1 A&B/?#")).toBe("https://m/lookup?search=N-1%20A%26B%2F%3F%23");
  });

  it("does not double the slash when the base ends with one", () => {
    expect(managementUiLookupUrl("https://m/", "DAL2")).toBe("https://m/lookup?search=DAL2");
  });
});
