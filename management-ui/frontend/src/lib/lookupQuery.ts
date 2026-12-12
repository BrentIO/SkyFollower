// Every lookup type is alphanumeric plus, at most, a space or hyphen (e.g. "VP-CKA"); strips anything else as it's typed/pasted.
export function sanitizeQuery(raw: string): string {
  return raw.replace(/[^A-Za-z0-9 -]/g, "");
}

// The query a `?search=` value resolves to, or null when it is absent or sanitizes to nothing (view stays idle).
export function queryFromParam(raw: string | null): string | null {
  if (raw === null) return null;
  const trimmed = sanitizeQuery(raw).trim();
  return trimmed === "" ? null : trimmed;
}
