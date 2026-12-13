"""Per-condition evaluation cost, to re-check rules_engine._PRIORITY when a condition type is added.

Run from the repo root: python message-processor/tools/benchmark_conditions.py [iterations]
"""

from __future__ import annotations

import json
import os
import sys
import timeit
from types import SimpleNamespace
from unittest.mock import MagicMock

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [_ROOT, os.path.join(_ROOT, "message-processor")]

from rules_engine import _PRIORITY, RulesEngine  # noqa: E402

AREAS = {"type": "FeatureCollection", "features": [{
    "type": "Feature",
    "properties": {"identifier": "BOX", "name": "BOX"},
    "geometry": {"type": "Polygon", "coordinates": [[
        [-90.0, 30.0], [-90.0, 31.0], [-89.0, 31.0], [-89.0, 30.0], [-90.0, 30.0],
    ]]},
}]}

CASES = [
    ("altitude", "maximum", "40000"),
    ("velocity", "maximum", "600"),
    ("heading", "equals", "200,300"),
    ("vertical_speed", "minimum", "-5000"),
    ("date", "minimum", "2000-01-01"),
    ("area", "equals", "BOX"),
    ("ident", "equals", "DAL2"),
    ("squawk", "equals", "1200"),
    ("military", "equals", "false"),
    ("receiver_source", "equals", ["1090", "978"]),
    ("operator_airline_designator", "equals", "DAL"),
    ("aircraft_type_designator", "equals", "B752"),
    ("aircraft_registration", "equals", "N123DL"),
    ("aircraft_icao_hex", "equals", "A8AE7F"),
    ("aircraft_powerplant_count", "equals", "2"),
    ("wake_turbulence_category", "equals", "medium"),
    ("matched_rules", "in_list", ["a", "b", "c"]),
    ("aircraft_registration_country", "in_list", ["US"]),
    ("aircraft_registration_country", "in_list", ["US", "CA", "GB"]),
    ("aircraft_registration_country", "in_list",
     ["US", "CA", "GB", "DE", "FR", "NL", "SE", "NO", "DK", "FI"]),
]

FLIGHT = SimpleNamespace(
    icao_hex="A8AE7F", ident="DAL2", squawk="1200", matched_rules=[],
    receiver_sources=["1090"],
    aircraft={"military": False, "type_designator": "B752", "registration": "N123DL",
              "powerplant": {"count": 2}, "wake_turbulence_category": "medium",
              "country_code": "US"},
    operator={"airline_designator": "DAL"},
    positions=[SimpleNamespace(latitude=30.5, longitude=-89.5, altitude=35000)],
    velocities=[SimpleNamespace(velocity=450.0, heading=270.0, vertical_speed=0)],
)


def main() -> None:
    iterations = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    engine = RulesEngine(MagicMock())
    assert engine.load_areas_json(json.dumps(AREAS))
    results = []
    for i, (ctype, op, value) in enumerate(CASES):
        rule = {"name": f"r{i}", "identifier": f"r{i}", "enabled": True,
                "conditions": [{"type": ctype, "operator": op, "value": value}]}
        assert engine.load_rules_json(json.dumps([rule])), engine.last_error
        cond = engine._rules[0]["conditions"][0]
        best = min(timeit.repeat(lambda: engine._evaluate_condition(cond, FLIGHT),
                                 number=iterations, repeat=5)) / iterations
        label = ctype if ctype != "aircraft_registration_country" else f"{ctype} ({len(value)} codes)"
        results.append((best * 1e9, label, ctype))

    print(f"{'ns/call':>9}  {'priority':>8}  condition")
    for ns, label, ctype in sorted(results):
        print(f"{ns:9.0f}  {_PRIORITY[ctype]:8d}  {label}")


if __name__ == "__main__":
    main()
