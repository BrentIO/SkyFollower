import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { OperatorRecord, RouteLookup } from "../api/reference";
import { OperatorResultView, RouteResultView } from "./LookupView";

const lines = (html: string) => html.split(/<\/div>|<\/span>/).map((s) => s.replace(/<[^>]*>/g, "").trim()).filter(Boolean);

const operator = (callsign?: string) =>
  ({ airline_designator: "QFA", name: "Qantas Airways Limited", country: "Australia", ...(callsign ? { callsign } : {}) }) as OperatorRecord;
const route = (callsign?: string) =>
  ({ ident: "QFA1", operator: operator(callsign), stops: [] }) as unknown as RouteLookup;

describe("OperatorResultView", () => {
  it("puts name, callsign and country on separate lines", () => {
    expect(lines(renderToStaticMarkup(<OperatorResultView data={operator("QANTAS")} />))).toEqual([
      "QFA",
      "Qantas Airways Limited",
      "&quot;QANTAS&quot;",
      "Australia",
    ]);
  });

  it("renders no callsign line without a callsign", () => {
    const out = renderToStaticMarkup(<OperatorResultView data={operator()} />);
    expect(lines(out)).toEqual(["QFA", "Qantas Airways Limited", "Australia"]);
    expect(out).not.toContain("italic");
  });
});

describe("RouteResultView", () => {
  it("puts name, callsign and country on separate lines", () => {
    expect(lines(renderToStaticMarkup(<RouteResultView data={route("QANTAS")} />))).toEqual([
      "QFA1",
      "Qantas Airways Limited",
      "&quot;QANTAS&quot;",
      "Australia",
    ]);
  });

  it("renders no callsign line without a callsign", () => {
    const out = renderToStaticMarkup(<RouteResultView data={route()} />);
    expect(lines(out)).toEqual(["QFA1", "Qantas Airways Limited", "Australia"]);
    expect(out).not.toContain("italic");
  });
});
