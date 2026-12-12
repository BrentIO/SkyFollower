export function managementUiLookupUrl(managementUiUrl: string | null, value: string): string | null {
  if (managementUiUrl == null || managementUiUrl === "") return null;
  return `${managementUiUrl.replace(/\/+$/, "")}/lookup?search=${encodeURIComponent(value)}`;
}
