"""
Tests for message-processor/rules_engine.py.

Uses a lightweight FlightStub instead of the full Flight class so this test
module has no dependency on the message processor's main.py or SQLite.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional
from unittest.mock import MagicMock

import pytest

# See test_processor.py's top-of-file comment for why this registration is
# inlined here rather than in a conftest.py.
_HERE = os.path.dirname(os.path.abspath(__file__))
_MESSAGE_PROCESSOR_DIR = os.path.dirname(_HERE)
_REPO_ROOT = os.path.dirname(_MESSAGE_PROCESSOR_DIR)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

if "message_processor" not in sys.modules:
    _spec = importlib.util.spec_from_file_location(
        "message_processor",
        os.path.join(_MESSAGE_PROCESSOR_DIR, "__init__.py"),
        submodule_search_locations=[_MESSAGE_PROCESSOR_DIR],
    )
    _pkg = importlib.util.module_from_spec(_spec)
    _pkg.__path__ = [_MESSAGE_PROCESSOR_DIR]
    _pkg.__package__ = "message_processor"
    sys.modules["message_processor"] = _pkg
    _spec.loader.exec_module(_pkg)

from message_processor.rules_engine import (  # noqa: E402
    RulesEngine,
    _PRIORITY,
    _VALID_CONDITION_TYPES,
)


# ---------------------------------------------------------------------------
# Minimal flight and sub-object stubs
# ---------------------------------------------------------------------------

@dataclass
class PosStub:
    timestamp: float = 0.0
    latitude: Optional[float] = None
    longitude: Optional[float] = None
    altitude: Optional[int] = None


@dataclass
class VelStub:
    timestamp: float = 0.0
    velocity: Optional[float] = None
    heading: Optional[float] = None
    vertical_speed: Optional[int] = None


@dataclass
class FlightStub:
    icao_hex: str = "A8AE7F"
    ident: str = ""
    squawk: str = ""
    aircraft: dict = field(default_factory=dict)
    operator: dict = field(default_factory=dict)
    positions: list = field(default_factory=list)
    velocities: list = field(default_factory=list)
    matched_rules: list = field(default_factory=list)
    receiver_sources: list = field(default_factory=list)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _sha(text: str) -> str:
    """SHA-256 of a config body -- what reload_if_changed() now records as
    the loaded rules_version/areas_version (see RulesEngine._reload_config)."""
    return hashlib.sha256(text.encode()).hexdigest()


def _engine_with_rules(rules: list, areas: dict | None = None) -> RulesEngine:
    engine = _bare_engine()
    # Areas must be loaded before rules so that area condition validation can
    # check that the referenced area name exists.
    if areas:
        ok2 = engine.load_areas_json(json.dumps(areas))
        assert ok2, "Failed to load areas in test setup"
    ok = engine.load_rules_json(json.dumps(rules))
    assert ok, "Failed to load rules in test setup"
    return engine


def _bare_engine() -> RulesEngine:
    redis = MagicMock()
    return RulesEngine(redis)


def _rule(
    identifier: str, conditions: list, enabled: bool = True,
    force_archive: Optional[bool] = None,
) -> dict:
    rule = {
        "name": identifier,
        "identifier": identifier,
        "enabled": enabled,
        "conditions": conditions,
    }
    if force_archive is not None:
        rule["force_archive"] = force_archive
    return rule


def _cond(ctype: str, operator: str, value) -> dict:
    return {"type": ctype, "operator": operator, "value": value}


# ---------------------------------------------------------------------------
# Rules loading
# ---------------------------------------------------------------------------

class TestLoadRules:
    def test_empty_array_loads(self):
        engine = _bare_engine()
        assert engine.load_rules_json("[]") is True

    def test_invalid_json_rejected(self):
        engine = _bare_engine()
        assert engine.load_rules_json("{not json}") is False

    def test_not_array_rejected(self):
        engine = _bare_engine()
        assert engine.load_rules_json('{"key": "value"}') is False

    def test_disabled_rule_skipped(self):
        engine = _engine_with_rules([_rule("r1", [_cond("altitude", "maximum", "5000")], enabled=False)])
        assert engine._rules == []

    def test_duplicate_identifier_rejected(self):
        rules = [
            _rule("dup", [_cond("altitude", "maximum", "5000")]),
            _rule("dup", [_cond("altitude", "minimum", "1000")]),
        ]
        engine = _bare_engine()
        assert engine.load_rules_json(json.dumps(rules)) is False

    def test_previous_rules_kept_on_invalid_reload(self):
        engine = _engine_with_rules([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        engine.load_rules_json("{bad json}")
        assert len(engine._rules) == 1

    def test_conditions_sorted_by_priority(self):
        rules = [_rule("r1", [
            _cond("area", "equals", "NOWHERE"),
            _cond("altitude", "maximum", "5000"),
        ])]
        # area validation will fail if areas not loaded; test sorting with two cheap conditions
        rules2 = [_rule("r1", [
            _cond("altitude", "maximum", "5000"),
            _cond("ident", "equals", "DAL1"),
        ])]
        engine = _engine_with_rules(rules2)
        assert engine._rules[0]["conditions"][0]["type"] == "ident"
        assert engine._rules[0]["conditions"][1]["type"] == "altitude"

    def test_identifier_with_space_rejected(self):
        rules = [_rule("my rule", [_cond("altitude", "maximum", "5000")])]
        engine = _bare_engine()
        assert engine.load_rules_json(json.dumps(rules)) is False
        assert "space" in engine.last_error

    def test_empty_identifier_rejected(self):
        rules = [_rule("", [_cond("altitude", "maximum", "5000")])]
        engine = _bare_engine()
        assert engine.load_rules_json(json.dumps(rules)) is False


# ---------------------------------------------------------------------------
# Strict vs. lenient rule loading (message processor's lenient reload vs.
# management-ui's strict save-time validation)
# ---------------------------------------------------------------------------

class TestStrictVsLenientLoad:
    def test_strict_mode_rejects_all_on_one_bad_rule(self):
        """load_rules_json (management-ui's save-time gate) is strict by
        default: one invalid rule rejects the whole ruleset."""
        rules = [
            _rule("good", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("area", "equals", "NOWHERE")]),  # dangling area reference
        ]
        engine = _bare_engine()
        assert engine.load_rules_json(json.dumps(rules)) is False
        assert engine._rules == []
        assert "bad" in engine.last_error

    def test_lenient_mode_loads_valid_subset_skips_bad_one(self):
        """_load_rules(strict=False) — used only by reload_if_changed() — skips
        just the invalid rule and still loads every other valid rule."""
        rules = [
            _rule("good1", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("area", "equals", "NOWHERE")]),  # dangling area reference
            _rule("good2", [_cond("ident", "equals", "DAL1")]),
        ]
        engine = _bare_engine()
        assert engine._load_rules(json.dumps(rules), strict=False) is True
        loaded_identifiers = {r["identifier"] for r in engine._rules}
        assert loaded_identifiers == {"good1", "good2"}
        assert "bad" in engine.last_error

    def test_lenient_mode_multiple_bad_rules_each_skipped(self):
        """Multiple independently-bad rules are each skipped without
        affecting the loading of any other valid rule."""
        rules = [
            _rule("good1", [_cond("altitude", "maximum", "5000")]),
            _rule("bad1", [_cond("area", "equals", "NOWHERE")]),
            _rule("good2", [_cond("ident", "equals", "DAL1")]),
            _rule("bad2", [_cond("area", "equals", "STILL_NOWHERE")]),
            _rule("good3", [_cond("squawk", "equals", "7500")]),
        ]
        engine = _bare_engine()
        assert engine._load_rules(json.dumps(rules), strict=False) is True
        loaded_identifiers = {r["identifier"] for r in engine._rules}
        assert loaded_identifiers == {"good1", "good2", "good3"}
        assert "bad1" in engine.last_error
        assert "bad2" in engine.last_error

    def test_lenient_mode_still_rejects_malformed_root(self):
        """Lenient mode only relaxes per-rule validation — a malformed
        top-level payload (bad JSON, not an array) is still rejected outright."""
        engine = _bare_engine()
        assert engine._load_rules("{not json}", strict=False) is False
        assert engine._load_rules('{"key": "value"}', strict=False) is False


# ---------------------------------------------------------------------------
# force_archive rule-level flag
# ---------------------------------------------------------------------------

class TestForceArchiveFlag:
    def test_absent_defaults_to_false(self):
        engine = _engine_with_rules([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        assert engine._rules[0]["force_archive"] is False

    def test_true_is_staged(self):
        engine = _engine_with_rules([
            _rule("r1", [_cond("altitude", "maximum", "5000")], force_archive=True),
        ])
        assert engine._rules[0]["force_archive"] is True

    def test_false_is_staged(self):
        engine = _engine_with_rules([
            _rule("r1", [_cond("altitude", "maximum", "5000")], force_archive=False),
        ])
        assert engine._rules[0]["force_archive"] is False

    def test_non_boolean_rejected(self):
        rule = _rule("r1", [_cond("altitude", "maximum", "5000")])
        rule["force_archive"] = "yes"
        engine = _bare_engine()
        assert engine.load_rules_json(json.dumps([rule])) is False

    def test_not_a_condition_type(self):
        """force_archive is a rule-level property, not a condition — it must
        not appear in, or be confused with, the conditions[] validation."""
        engine = _engine_with_rules([
            _rule("r1", [_cond("altitude", "maximum", "5000")], force_archive=True),
        ])
        types = [c["type"] for c in engine._rules[0]["conditions"]]
        assert "force_archive" not in types

    def test_multiple_independent_rules_can_each_set_it(self):
        """The whole point of using a rule-level flag instead of a reserved
        identifier — any number of independent rules can each force
        archival, not just one."""
        rules = [
            _rule("aircraft-of-interest", [_cond("aircraft_icao_hex", "equals", "A8AE7F")], force_archive=True),
            _rule("area-of-interest", [_cond("area", "equals", "HOME")], force_archive=True),
            _rule("unrelated-notification", [_cond("military", "equals", "true")]),
        ]
        engine = _engine_with_rules(rules, areas={
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "Home", "identifier": "HOME"},
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]],
                },
            }],
        })
        flagged = [r["identifier"] for r in engine._rules if r["force_archive"]]
        assert flagged == ["aircraft-of-interest", "area-of-interest"]


# ---------------------------------------------------------------------------
# Condition type validation
# ---------------------------------------------------------------------------

class TestConditionValidation:
    def test_altitude_rejects_equals(self):
        engine = _bare_engine()
        assert engine.load_rules_json(json.dumps([
            _rule("r", [_cond("altitude", "equals", "5000")])
        ])) is False

    def test_velocity_rejects_equals(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("velocity", "equals", "300")])
        ])) is False

    def test_altitude_accepts_boundary_values(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r1", [_cond("altitude", "minimum", "0")]),
        ])) is True
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r2", [_cond("altitude", "maximum", "65000")]),
        ])) is True

    def test_altitude_rejects_out_of_range(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("altitude", "minimum", "-1")])
        ])) is False
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("altitude", "maximum", "65001")])
        ])) is False

    def test_velocity_accepts_boundary_values(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r1", [_cond("velocity", "minimum", "0")]),
        ])) is True
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r2", [_cond("velocity", "maximum", "1334")]),
        ])) is True

    def test_velocity_rejects_out_of_range(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("velocity", "maximum", "1335")])
        ])) is False

    def test_vertical_speed_accepts_boundary_values(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r1", [_cond("vertical_speed", "minimum", "-10000")]),
        ])) is True
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r2", [_cond("vertical_speed", "maximum", "10000")]),
        ])) is True

    def test_vertical_speed_rejects_out_of_range(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("vertical_speed", "minimum", "-10001")])
        ])) is False
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("vertical_speed", "maximum", "10001")])
        ])) is False

    def test_aircraft_powerplant_count_accepts_boundary_values(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r1", [_cond("aircraft_powerplant_count", "equals", "0")]),
        ])) is True
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r2", [_cond("aircraft_powerplant_count", "maximum", "99")]),
        ])) is True

    def test_aircraft_powerplant_count_rejects_out_of_range(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_powerplant_count", "minimum", "-1")])
        ])) is False
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_powerplant_count", "maximum", "100")])
        ])) is False

    def test_heading_rejects_non_equals(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("heading", "minimum", "090,180")])
        ])) is False

    def test_heading_rejects_single_value(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("heading", "equals", "090")])
        ])) is False

    def test_heading_rejects_out_of_range(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("heading", "equals", "090,400")])
        ])) is False

    def test_squawk_must_be_4_digits(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("squawk", "equals", "123")])
        ])) is False

    def test_squawk_must_be_octal(self):
        # Squawk codes are 4-digit octal -- a transponder can never send 8
        # or 9 in any position.
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("squawk", "equals", "0589")])
        ])) is False

    def test_aircraft_icao_hex_must_be_6_chars(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_icao_hex", "equals", "ABC")])
        ])) is False

    def test_aircraft_icao_hex_must_be_hexadecimal(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_icao_hex", "equals", "GGGGGG")])
        ])) is False

    def test_aircraft_type_must_be_4_chars(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_type_designator", "equals", "B7")])
        ])) is False

    def test_aircraft_registration_must_be_at_least_2_chars(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_registration", "equals", "N")])
        ])) is False

    def test_aircraft_registration_rejects_invalid_characters(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_registration", "equals", "N659DL!")])
        ])) is False

    def test_aircraft_registration_rejects_leading_or_trailing_hyphen(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_registration", "equals", "-N659DL")])
        ])) is False
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_registration", "equals", "N659DL-")])
        ])) is False

    def test_operator_designator_must_be_3_chars(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("operator_airline_designator", "equals", "DA")])
        ])) is False

    def test_wake_turbulence_category_rejects_unknown(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("wake_turbulence_category", "equals", "jumbo")])
        ])) is False

    def test_receiver_source_rejects_non_equals(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "in_list", ["1090"])])
        ])) is False

    def test_receiver_source_must_be_list(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "equals", "1090")])
        ])) is False

    def test_receiver_source_rejects_empty_list(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "equals", [])])
        ])) is False

    def test_receiver_source_rejects_all_three(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "equals", ["1090", "978", "EXTERNAL"])])
        ])) is False

    def test_receiver_source_rejects_duplicates(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "equals", ["1090", "1090"])])
        ])) is False

    def test_receiver_source_rejects_unknown_value(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "equals", ["4096"])])
        ])) is False

    def test_receiver_source_accepts_two_values(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("receiver_source", "equals", ["1090", "978"])])
        ])) is True

    def test_matched_rules_must_be_list(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("matched_rules", "in_list", "r1")])
        ])) is False

    def test_matched_rules_rejects_equals(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("matched_rules", "equals", ["r1"])])
        ])) is False

    def test_date_yyyy_mm_dd_valid(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "minimum", "2026-12-24")])
        ])) is True

    def test_date_datetime_z_valid(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "minimum", "2026-12-24T22:00Z")])
        ])) is True

    def test_date_datetime_without_z_rejected(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "minimum", "2026-12-24T22:00")])
        ])) is False

    def test_date_invalid_format_rejected(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "minimum", "24/12/2026")])
        ])) is False

    def test_date_rejects_equals(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "equals", "2026-12-24")])
        ])) is False

    def test_date_rejects_in_list(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "in_list", ["2026-12-24"])])
        ])) is False

    def test_date_rejects_not_in_list(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("date", "not_in_list", ["2026-12-24"])])
        ])) is False


# ---------------------------------------------------------------------------
# Altitude evaluation
# ---------------------------------------------------------------------------

class TestAltitudeEval:
    def _engine(self):
        return _engine_with_rules([
            _rule("below_10k", [_cond("altitude", "maximum", "10000")]),
            _rule("above_5k",  [_cond("altitude", "minimum",  "5000")]),
        ])

    def test_below_max(self):
        e = self._engine()
        f = FlightStub(positions=[PosStub(altitude=8000)])
        matched = [r["identifier"] for r in e.evaluate(f)]
        assert "below_10k" in matched
        assert "above_5k" in matched

    def test_above_max_no_match(self):
        e = self._engine()
        f = FlightStub(positions=[PosStub(altitude=15000)])
        assert not any(r["identifier"] == "below_10k" for r in e.evaluate(f))

    def test_no_position_no_match(self):
        e = self._engine()
        f = FlightStub()
        assert e.evaluate(f) == []

    def test_none_altitude_no_match(self):
        e = self._engine()
        f = FlightStub(positions=[PosStub(altitude=None)])
        assert e.evaluate(f) == []


# ---------------------------------------------------------------------------
# Heading evaluation — including wrap-around
# ---------------------------------------------------------------------------

class TestHeadingEval:
    def _engine(self):
        return _engine_with_rules([
            _rule("northbound", [_cond("heading", "equals", "340,020")]),
            _rule("eastbound",  [_cond("heading", "equals", "045,135")]),
        ])

    def test_northbound_at_000(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(heading=0)])
        matched = [r["identifier"] for r in e.evaluate(f)]
        assert "northbound" in matched

    def test_northbound_at_355(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(heading=355)])
        assert "northbound" in [r["identifier"] for r in e.evaluate(f)]

    def test_northbound_at_020_boundary(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(heading=20)])
        assert "northbound" in [r["identifier"] for r in e.evaluate(f)]

    def test_northbound_at_021_no_match(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(heading=21)])
        assert "northbound" not in [r["identifier"] for r in e.evaluate(f)]

    def test_eastbound_at_090(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(heading=90)])
        assert "eastbound" in [r["identifier"] for r in e.evaluate(f)]

    def test_southbound_no_match(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(heading=180)])
        assert e.evaluate(f) == []


# ---------------------------------------------------------------------------
# Vertical speed — sign-aware
# ---------------------------------------------------------------------------

class TestVerticalSpeedEval:
    """
    Vertical speed semantics for negative thresholds (legacy-compatible):
      minimum: N  (N < 0)  → vs < 0 AND vs <= N  ("descending at least |N| fpm")
      maximum: N  (N < 0)  → vs < 0 AND vs >= N  ("descending at most |N| fpm")
    So "minimum: -100" matches -500 (steeper); "maximum: -100" matches -50 (shallower).
    """

    def _engine(self):
        return _engine_with_rules([
            _rule("climbing",   [_cond("vertical_speed", "minimum", "500")]),
            _rule("steep_desc", [_cond("vertical_speed", "minimum", "-100")]),
            _rule("mild_desc",  [_cond("vertical_speed", "maximum", "-100")]),
        ])

    def test_climbing_1000_fpm(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=1000)])
        assert "climbing" in [r["identifier"] for r in e.evaluate(f)]

    def test_level_no_climb_match(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=0)])
        assert "climbing" not in [r["identifier"] for r in e.evaluate(f)]

    def test_steep_descent_matches_minimum_negative(self):
        # minimum: -100 → vs <= -100; -500 qualifies
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=-500)])
        assert "steep_desc" in [r["identifier"] for r in e.evaluate(f)]

    def test_shallow_descent_does_not_match_minimum_negative(self):
        # minimum: -100 → vs <= -100; -50 does not qualify
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=-50)])
        assert "steep_desc" not in [r["identifier"] for r in e.evaluate(f)]

    def test_mild_descent_matches_maximum_negative(self):
        # maximum: -100 → vs >= -100 (and vs < 0); -50 qualifies
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=-50)])
        assert "mild_desc" in [r["identifier"] for r in e.evaluate(f)]

    def test_steep_descent_does_not_match_maximum_negative(self):
        # maximum: -100 → vs >= -100; -500 does not qualify
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=-500)])
        assert "mild_desc" not in [r["identifier"] for r in e.evaluate(f)]

    def test_positive_vs_does_not_match_negative_threshold_rule(self):
        e = self._engine()
        f = FlightStub(velocities=[VelStub(vertical_speed=200)])
        assert "steep_desc" not in [r["identifier"] for r in e.evaluate(f)]
        assert "mild_desc" not in [r["identifier"] for r in e.evaluate(f)]


# ---------------------------------------------------------------------------
# Date condition
# ---------------------------------------------------------------------------

class TestDateEval:
    def test_date_minimum_past_date_matches(self):
        engine = _engine_with_rules([_rule("r", [_cond("date", "minimum", "2000-01-01")])])
        f = FlightStub()
        assert engine.evaluate(f) != []

    def test_date_maximum_far_future_no_match(self):
        engine = _engine_with_rules([_rule("r", [_cond("date", "maximum", "2000-01-01")])])
        f = FlightStub()
        assert engine.evaluate(f) == []

    def test_datetime_minimum_past_matches(self):
        engine = _engine_with_rules([_rule("r", [_cond("date", "minimum", "2000-01-01T00:00Z")])])
        f = FlightStub()
        assert engine.evaluate(f) != []

    def test_datetime_maximum_far_future_no_match(self):
        engine = _engine_with_rules([_rule("r", [_cond("date", "maximum", "2000-01-01T00:00Z")])])
        f = FlightStub()
        assert engine.evaluate(f) == []

    def test_datetime_with_offset_minimum_past_matches(self):
        # -05:00 (US Eastern, standard time) instead of Z -- fromisoformat()
        # accepts any ISO 8601 offset, not just Z; comparison against
        # datetime.now(timezone.utc) is offset-correct either way.
        engine = _engine_with_rules([_rule("r", [_cond("date", "minimum", "2000-01-01T00:00:00-05:00")])])
        f = FlightStub()
        assert engine.evaluate(f) != []

    def test_datetime_with_offset_maximum_far_future_no_match(self):
        engine = _engine_with_rules([_rule("r", [_cond("date", "maximum", "2000-01-01T00:00:00-05:00")])])
        f = FlightStub()
        assert engine.evaluate(f) == []

    def test_datetime_missing_timezone_rejected(self):
        engine = _bare_engine()
        rules = [_rule("r", [_cond("date", "minimum", "2000-01-01T00:00:00")])]
        assert engine.load_rules_json(json.dumps(rules)) is False
        assert "timezone designator" in engine.last_error


# ---------------------------------------------------------------------------
# Other condition types
# ---------------------------------------------------------------------------

class TestIdentEval:
    def test_match(self):
        e = _engine_with_rules([_rule("r", [_cond("ident", "equals", "DAL659")])])
        assert e.evaluate(FlightStub(ident="DAL659")) != []

    def test_case_insensitive(self):
        e = _engine_with_rules([_rule("r", [_cond("ident", "equals", "DAL659")])])
        assert e.evaluate(FlightStub(ident="dal659")) != []

    def test_no_match(self):
        e = _engine_with_rules([_rule("r", [_cond("ident", "equals", "DAL659")])])
        assert e.evaluate(FlightStub(ident="UAL1")) == []


class TestMilitaryEval:
    def test_military_true(self):
        e = _engine_with_rules([_rule("r", [_cond("military", "equals", "true")])])
        f = FlightStub(aircraft={"military": True})
        assert e.evaluate(f) != []

    def test_military_false_no_match_for_true_rule(self):
        e = _engine_with_rules([_rule("r", [_cond("military", "equals", "true")])])
        f = FlightStub(aircraft={"military": False})
        assert e.evaluate(f) == []

    def test_missing_military_no_match(self):
        e = _engine_with_rules([_rule("r", [_cond("military", "equals", "true")])])
        assert e.evaluate(FlightStub()) == []


class TestReceiverSourceEval:
    def test_value_round_trips_as_original_list(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["1090", "978"])])])
        assert e._rules[0]["conditions"][0]["value"] == ["1090", "978"]

    def test_duplicate_flight_sources_match(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["1090"])])])
        assert e.evaluate(FlightStub(receiver_sources=["1090", "1090"])) != []

    def test_single_value_match(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["EXTERNAL"])])])
        f = FlightStub(receiver_sources=["EXTERNAL"])
        assert e.evaluate(f) != []

    def test_single_value_no_match(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["EXTERNAL"])])])
        f = FlightStub(receiver_sources=["1090"])
        assert e.evaluate(f) == []

    def test_two_values_matches_either(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["1090", "978"])])])
        assert e.evaluate(FlightStub(receiver_sources=["978"])) != []
        assert e.evaluate(FlightStub(receiver_sources=["1090"])) != []

    def test_no_overlap_no_match(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["1090", "978"])])])
        assert e.evaluate(FlightStub(receiver_sources=["EXTERNAL"])) == []

    def test_empty_receiver_sources_no_match(self):
        e = _engine_with_rules([_rule("r", [_cond("receiver_source", "equals", ["1090"])])])
        assert e.evaluate(FlightStub(receiver_sources=[])) == []

    def test_evaluated_before_a_later_expensive_condition(self):
        # receiver_source must run before area so a non-matching receiver_source short-circuits the rule
        # without ever touching the areas' shapely geometry.
        e = _engine_with_rules(
            [_rule("r", [
                _cond("receiver_source", "equals", ["EXTERNAL"]),
                _cond("area", "equals", "LI"),
            ])],
            areas={
                "type": "FeatureCollection",
                "features": [{
                    "type": "Feature",
                    "properties": {"identifier": "LI", "name": "LI"},
                    "geometry": {"type": "Polygon", "coordinates": [[
                        [0, 0], [0, 1], [1, 1], [1, 0], [0, 0],
                    ]]},
                }],
            },
        )
        f = FlightStub(receiver_sources=["1090"], positions=[PosStub(latitude=0.5, longitude=0.5)])
        assert e.evaluate(f) == []


class TestOperatorEval:
    def test_match(self):
        e = _engine_with_rules([_rule("r", [_cond("operator_airline_designator", "equals", "DAL")])])
        f = FlightStub(operator={"airline_designator": "DAL"})
        assert e.evaluate(f) != []

    def test_case_insensitive_storage(self):
        # value is normalised to upper at load time
        e = _engine_with_rules([_rule("r", [_cond("operator_airline_designator", "equals", "dal")])])
        f = FlightStub(operator={"airline_designator": "DAL"})
        assert e.evaluate(f) != []


class TestMatchedRulesEval:
    def test_in_list_match(self):
        e = _engine_with_rules([_rule("r2", [_cond("matched_rules", "in_list", ["r1"])])])
        f = FlightStub(matched_rules=["r1"])
        assert e.evaluate(f) != []

    def test_in_list_no_match(self):
        e = _engine_with_rules([_rule("r2", [_cond("matched_rules", "in_list", ["r1"])])])
        f = FlightStub(matched_rules=[])
        assert e.evaluate(f) == []

    def test_not_in_list_match(self):
        e = _engine_with_rules([_rule("r2", [_cond("matched_rules", "not_in_list", ["r1"])])])
        f = FlightStub(matched_rules=[])
        assert e.evaluate(f) != []

    def test_not_in_list_no_match(self):
        e = _engine_with_rules([_rule("r2", [_cond("matched_rules", "not_in_list", ["r1"])])])
        f = FlightStub(matched_rules=["r1"])
        assert e.evaluate(f) == []


class TestAircraftRegistrationCountry:
    def _engine(self, operator, value, extra=()):
        return _engine_with_rules(
            [_rule("r", [*extra, _cond("aircraft_registration_country", operator, value)])]
        )

    def test_in_list_matches(self):
        e = self._engine("in_list", ["US", "CA"])
        assert e.evaluate(FlightStub(aircraft={"country_code": "CA"})) != []

    def test_in_list_no_match(self):
        e = self._engine("in_list", ["US"])
        assert e.evaluate(FlightStub(aircraft={"country_code": "GB"})) == []

    def test_not_in_list(self):
        e = self._engine("not_in_list", ["US", "CA"])
        assert e.evaluate(FlightStub(aircraft={"country_code": "GB"})) != []
        assert e.evaluate(FlightStub(aircraft={"country_code": "US"})) == []

    def test_unknown_country_in_list_false(self):
        e = self._engine("in_list", ["US"])
        assert e.evaluate(FlightStub(aircraft={})) == []
        assert e.evaluate(FlightStub(aircraft={"country_code": None})) == []

    def test_unknown_country_not_in_list_true(self):
        e = self._engine("not_in_list", ["US"])
        assert e.evaluate(FlightStub(aircraft={})) != []

    def test_lower_case_input_normalised(self):
        e = self._engine("in_list", ["us", " gb "])
        assert e._rules[0]["conditions"][0]["value"] == ["US", "GB"]
        assert e.evaluate(FlightStub(aircraft={"country_code": "gb"})) != []

    @pytest.mark.parametrize("value", [[], "US", ["USA"], ["U"], ["U1"], [1], ["US", "us"], [""]])
    def test_malformed_value_rejected(self, value):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_registration_country", "in_list", value)])
        ])) is False

    def test_equals_rejected(self):
        assert _bare_engine().load_rules_json(json.dumps([
            _rule("r", [_cond("aircraft_registration_country", "equals", ["US"])])
        ])) is False

    def test_priority_after_wake_turbulence_category_before_altitude(self):
        e = _engine_with_rules([_rule("r", [
            _cond("wake_turbulence_category", "equals", "heavy"),
            _cond("aircraft_registration_country", "in_list", ["US"]),
            _cond("altitude", "maximum", "5000"),
        ])])
        assert [c["type"] for c in e._rules[0]["conditions"]] == [
            "wake_turbulence_category", "aircraft_registration_country", "altitude",
        ]

    def test_military_and_not_us(self):
        e = _engine_with_rules([_rule("r", [
            _cond("military", "equals", "true"),
            _cond("aircraft_registration_country", "not_in_list", ["US"]),
        ])])
        assert e.evaluate(FlightStub(icao_hex="43C000", aircraft={"military": True, "country_code": "GB"})) != []
        assert e.evaluate(FlightStub(icao_hex="AE0001", aircraft={"military": True, "country_code": "US"})) == []
        assert e.evaluate(FlightStub(aircraft={"military": False, "country_code": "GB"})) == []
        assert e.evaluate(FlightStub(aircraft={"military": True})) != []


class TestRuleFiresOnce:
    def test_already_matched_rule_skipped(self):
        e = _engine_with_rules([_rule("r1", [_cond("altitude", "maximum", "10000")])])
        f = FlightStub(
            positions=[PosStub(altitude=5000)],
            matched_rules=["r1"],  # already matched
        )
        assert e.evaluate(f) == []


class TestWakeTurbulenceEval:
    def test_heavy_match(self):
        e = _engine_with_rules([_rule("r", [_cond("wake_turbulence_category", "equals", "Heavy")])])
        f = FlightStub(aircraft={"wake_turbulence_category": "Heavy"})
        assert e.evaluate(f) != []

    def test_case_insensitive(self):
        e = _engine_with_rules([_rule("r", [_cond("wake_turbulence_category", "equals", "heavy")])])
        f = FlightStub(aircraft={"wake_turbulence_category": "Heavy"})
        assert e.evaluate(f) != []


# ---------------------------------------------------------------------------
# Area loading
# ---------------------------------------------------------------------------

def _area_feature(identifier: str = "LI", name: str = "Long Island") -> dict:
    props = {"name": name}
    if identifier is not None:
        props["identifier"] = identifier
    return {
        "type": "Feature",
        "properties": props,
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]],
        },
    }


class TestLoadAreas:
    def test_identifier_staged(self):
        engine = _bare_engine()
        ok = engine.load_areas_json(json.dumps({
            "type": "FeatureCollection",
            "features": [_area_feature(identifier="LI", name="Long Island")],
        }))
        assert ok is True
        assert engine._areas[0]["identifier"] == "LI"
        assert engine._areas[0]["name"] == "Long Island"

    def test_missing_identifier_skipped(self):
        engine = _bare_engine()
        ok = engine.load_areas_json(json.dumps({
            "type": "FeatureCollection",
            "features": [_area_feature(identifier=None)],
        }))
        assert ok is True
        assert engine._areas == []

    def test_identifier_with_space_skipped(self):
        engine = _bare_engine()
        ok = engine.load_areas_json(json.dumps({
            "type": "FeatureCollection",
            "features": [_area_feature(identifier="Long Island")],
        }))
        assert ok is True
        assert engine._areas == []

    def test_name_optional(self):
        engine = _bare_engine()
        ok = engine.load_areas_json(json.dumps({
            "type": "FeatureCollection",
            "features": [_area_feature(identifier="LI", name="")],
        }))
        assert ok is True
        assert engine._areas[0]["identifier"] == "LI"

    def test_linestring_area_skipped(self):
        # Point/LineString areas are valid in the areas editor but are not
        # usable in an `area` rule condition -- only Polygon areas are.
        engine = _bare_engine()
        feature = _area_feature(identifier="ILS17L")
        feature["geometry"] = {"type": "LineString", "coordinates": [[0, 0], [1, 1]]}
        ok = engine.load_areas_json(json.dumps({
            "type": "FeatureCollection",
            "features": [feature],
        }))
        assert ok is True
        assert engine._areas == []

    def test_point_area_skipped(self):
        engine = _bare_engine()
        feature = _area_feature(identifier="WAYPOINT")
        feature["geometry"] = {"type": "Point", "coordinates": [0, 0]}
        ok = engine.load_areas_json(json.dumps({
            "type": "FeatureCollection",
            "features": [feature],
        }))
        assert ok is True
        assert engine._areas == []


# ---------------------------------------------------------------------------
# Area evaluation
# ---------------------------------------------------------------------------

LONG_ISLAND = {
    "type": "FeatureCollection",
    "features": [{
        "type": "Feature",
        "properties": {"name": "Long Island", "identifier": "LI"},
        "geometry": {
            "type": "Polygon",
            "coordinates": [[
                [-73.8, 40.83], [-73.97, 40.73], [-74.04, 40.55],
                [-73.77, 40.54], [-73.25, 40.59], [-72.71, 40.74],
                [-71.86, 40.97], [-71.81, 41.04], [-71.90, 41.15],
                [-72.12, 41.22], [-72.36, 41.17], [-72.70, 41.04],
                [-72.84, 41.05], [-73.20, 40.99], [-73.55, 40.95],
                [-73.8, 40.83],
            ]],
        },
    }],
}


class TestAreaEval:
    def _engine(self):
        return _engine_with_rules(
            [_rule("over_li", [_cond("area", "equals", "LI")])],
            areas=LONG_ISLAND,
        )

    def test_point_inside(self):
        e = self._engine()
        # Middle of Long Island
        f = FlightStub(positions=[PosStub(latitude=40.8, longitude=-73.0)])
        assert e.evaluate(f) != []

    def test_point_outside(self):
        e = self._engine()
        # Over New Jersey
        f = FlightStub(positions=[PosStub(latitude=40.7, longitude=-74.5)])
        assert e.evaluate(f) == []

    def test_no_position_no_match(self):
        e = self._engine()
        assert e.evaluate(FlightStub()) == []

    def test_bounding_box_fast_path(self):
        e = self._engine()
        # Way outside — should short-circuit at bounding box
        f = FlightStub(positions=[PosStub(latitude=51.5, longitude=-0.1)])
        assert e.evaluate(f) == []


# ---------------------------------------------------------------------------
# Reload behaviour
# ---------------------------------------------------------------------------

class TestReloadIfChanged:
    def test_reloads_when_version_changes(self):
        redis = MagicMock()
        engine = RulesEngine(redis)

        rules_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        areas_json = json.dumps({"type": "FeatureCollection", "features": []})

        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": rules_json,
            "config:areas": areas_json,
        }.get(key)

        engine.reload_if_changed()
        assert len(engine._rules) == 1
        assert engine._rules_version == _sha(rules_json)

    def test_public_version_properties_expose_loaded_hash(self):
        redis = MagicMock()
        engine = RulesEngine(redis)
        assert engine.rules_version is None
        assert engine.areas_version is None

        rules_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        areas_json = json.dumps({"type": "FeatureCollection", "features": []})
        redis.get.side_effect = lambda key: {
            "config:rules:version": "ruleshash",
            "config:areas:version": "areashash",
            "config:rules": rules_json,
            "config:areas": areas_json,
        }.get(key)

        engine.reload_if_changed()
        assert engine.rules_version == _sha(rules_json)
        assert engine.areas_version == _sha(areas_json)

    def test_no_reload_when_version_unchanged(self):
        redis = MagicMock()
        engine = RulesEngine(redis)
        engine._rules_version = "v1"
        engine._areas_version = "a1"

        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
        }.get(key)

        reloaded = engine.reload_if_changed()
        assert reloaded is False

    def test_redis_error_does_not_crash(self):
        redis = MagicMock()
        redis.get.side_effect = ConnectionError("Redis down")
        engine = RulesEngine(redis)
        engine.reload_if_changed()  # should not raise

    # --- self-heal: missing / skewed config:*:version key -------------------

    def test_loads_rules_when_version_key_is_absent(self):
        """The reported bug: Redis has config:rules but no
        config:rules:version (older deployment, partial restore, manual
        seed). A processor must still load those rules on its next poll,
        with no UI save."""
        redis = MagicMock()
        engine = RulesEngine(redis)
        rules_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        redis.get.side_effect = lambda key: {
            "config:rules": rules_json,
            # config:rules:version deliberately absent
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        assert [r["identifier"] for r in engine._rules] == ["r1"]
        assert engine.rules_version == _sha(rules_json)

    def test_loads_areas_when_version_key_is_absent(self):
        redis = MagicMock()
        engine = RulesEngine(redis)
        areas_json = json.dumps({
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "zone", "identifier": "ZONE"},
                "geometry": {"type": "Polygon", "coordinates": [
                    [[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]
                ]},
            }],
        })
        redis.get.side_effect = lambda key: {"config:areas": areas_json}.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        assert len(engine._areas) == 1
        assert engine.areas_version == _sha(areas_json)

    def test_no_repeated_reload_once_version_key_absent_rules_loaded(self):
        """A missing version key means one body fetch per poll, but the
        body is only *reloaded* the first time -- a subsequent identical
        poll is a no-op."""
        redis = MagicMock()
        engine = RulesEngine(redis)
        rules_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        redis.get.side_effect = lambda key: {"config:rules": rules_json}.get(key)

        assert engine.reload_if_changed() is True
        assert engine.reload_if_changed() is False
        assert engine.reload_if_changed() is False

    def test_empty_ruleset_does_not_reload_every_poll(self):
        """config:rules == "[]" (a deployment with no rules configured):
        loads once, then every later poll is a no-op -- not a fresh
        _load_rules() call each time that would churn last_error."""
        redis = MagicMock()
        engine = RulesEngine(redis)
        redis.get.side_effect = lambda key: {
            "config:rules": "[]",
            "config:rules:version": _sha("[]"),
        }.get(key)

        assert engine.reload_if_changed() is True   # first load
        assert engine.reload_if_changed() is False
        assert engine.reload_if_changed() is False

    def test_skewed_version_key_unchanged_body_adopts_real_hash(self):
        """config:rules:version exists but doesn't match sha256(body) (a
        failure between the two non-atomic SETs). If the body is what we
        already loaded, don't reload -- but adopt the true hash so the
        published version sensor stops matching the skewed key."""
        redis = MagicMock()
        engine = RulesEngine(redis)
        rules_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        engine._rules = [{"identifier": "r1"}]
        engine._rules_version = _sha(rules_json)
        redis.get.side_effect = lambda key: {
            "config:rules:version": "skewed-does-not-match-body",
            "config:rules": rules_json,
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is False
        assert engine.rules_version == _sha(rules_json)

    def test_skewed_version_key_changed_body_reloads(self):
        """A skewed version key must not mask an actually-changed body."""
        redis = MagicMock()
        engine = RulesEngine(redis)
        old_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        new_json = json.dumps([_rule("r2", [_cond("altitude", "minimum", "1000")])])
        engine._rules = [{"identifier": "r1"}]
        engine._rules_version = _sha(old_json)
        redis.get.side_effect = lambda key: {
            "config:rules:version": "still-the-old-skewed-value",
            "config:rules": new_json,
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        assert [r["identifier"] for r in engine._rules] == ["r2"]
        assert engine.rules_version == _sha(new_json)

    def test_reload_is_lenient_and_loads_valid_subset(self):
        """A ruleset with one invalid rule (dangling area reference) pushed
        to Redis still results in every other valid rule loading via the
        periodic reload_if_changed() poll, and rules_version advances to the
        hash of the ruleset actually attempted (not frozen at the stale
        value)."""
        redis = MagicMock()
        engine = RulesEngine(redis)

        # Areas are already up to date (unchanged version) so this reload
        # cycle only touches rules. See TestLastErrorNotClobberedAcrossSubsystems
        # below for coverage of a same-cycle rules + areas reload.
        engine._areas_version = "a1"

        rules = [
            _rule("good", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("velocity", "equals", "100")]),  # velocity doesn't support 'equals'
        ]
        rules_json = json.dumps(rules)

        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": rules_json,
        }.get(key)

        reloaded = engine.reload_if_changed()
        assert reloaded is True
        assert [r["identifier"] for r in engine._rules] == ["good"]
        assert engine.rules_version == _sha(rules_json)
        assert "bad" in engine.last_error

    def test_reload_picks_up_fix_on_next_poll(self):
        """Once the previously-bad rule is fixed (or removed), the next
        poll cycle picks it up exactly as any other rule change would."""
        redis = MagicMock()
        engine = RulesEngine(redis)

        bad_rules_json = json.dumps([
            _rule("good", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("area", "equals", "NOWHERE")]),
        ])
        areas_json = json.dumps({"type": "FeatureCollection", "features": []})

        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": bad_rules_json,
            "config:areas": areas_json,
        }.get(key)
        engine.reload_if_changed()
        assert [r["identifier"] for r in engine._rules] == ["good"]

        fixed_rules_json = json.dumps([
            _rule("good", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("altitude", "minimum", "1000")]),
        ])
        redis.get.side_effect = lambda key: {
            "config:rules:version": "v2",
            "config:areas:version": "a1",
            "config:rules": fixed_rules_json,
            "config:areas": areas_json,
        }.get(key)

        reloaded = engine.reload_if_changed()
        assert reloaded is True
        assert {r["identifier"] for r in engine._rules} == {"good", "bad"}
        assert engine.rules_version == _sha(fixed_rules_json)
        assert engine.last_error is None

    def test_cold_start_area_referencing_rule_loads_on_first_poll(self):
        """Regression coverage: on a cold start, both config:rules and
        config:areas are present and valid for the very first poll. Areas
        must reload before rules within reload_if_changed() so an
        area-referencing rule is validated against a fully populated
        self._areas rather than being dropped by a startup ordering race."""
        redis = MagicMock()
        engine = RulesEngine(redis)

        areas_json = json.dumps({
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"name": "zone", "identifier": "ZONE"},
                "geometry": {"type": "Polygon", "coordinates": [
                    [[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]
                ]},
            }],
        })
        rules_json = json.dumps([_rule("in_zone", [_cond("area", "equals", "ZONE")])])

        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": rules_json,
            "config:areas": areas_json,
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        assert [r["identifier"] for r in engine._rules] == ["in_zone"]
        assert engine.last_error is None


class TestLastErrorNotClobberedAcrossSubsystems:
    """Regression coverage for the last_error clobber bug: reload_if_changed()
    runs the rules reload and then the areas reload in the same poll cycle
    when both config:rules:version and config:areas:version have changed.
    A lenient rules reload that skips one or more invalid rules sets
    last_error to a summary of what was skipped; a subsequent, successful
    areas reload in that same cycle must not silently erase it."""

    def test_rules_skip_summary_survives_same_cycle_areas_success(self):
        rules = [
            _rule("good", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("velocity", "equals", "100")]),  # velocity doesn't support 'equals'
        ]
        rules_json = json.dumps(rules)
        areas_json = json.dumps({"type": "FeatureCollection", "features": []})

        redis = MagicMock()
        engine = RulesEngine(redis)
        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": rules_json,
            "config:areas": areas_json,
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        # Both subsystems actually reloaded in this cycle.
        assert engine.rules_version == _sha(rules_json)
        assert engine.areas_version == _sha(areas_json)
        assert [r["identifier"] for r in engine._rules] == ["good"]
        # The rules-skip summary must still be visible after the areas
        # reload ran (and succeeded) in the same cycle.
        assert engine.last_error is not None
        assert "bad" in engine.last_error

    def test_areas_only_successful_reload_sets_no_stale_error(self):
        """With no rules-skip summary pending, an areas-only reload cycle
        behaves exactly as before: no error where none exists."""
        areas_json = json.dumps({"type": "FeatureCollection", "features": []})

        redis = MagicMock()
        engine = RulesEngine(redis)
        # Rules unchanged this cycle: a non-empty loaded set whose hash
        # matches the version key, so the rules fast-path skips entirely.
        rules_json = json.dumps([_rule("r1", [_cond("altitude", "maximum", "5000")])])
        engine._rules = [{"identifier": "r1"}]
        engine._rules_version = _sha(rules_json)
        redis.get.side_effect = lambda key: {
            "config:rules:version": _sha(rules_json),
            "config:areas:version": "a1",
            "config:areas": areas_json,
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        assert engine.areas_version == _sha(areas_json)
        assert engine.last_error is None

    def test_rules_only_lenient_reload_still_sets_summary(self):
        """With areas unchanged this cycle, a lenient rules reload that
        skips an invalid rule still sets last_error exactly as before."""
        rules = [
            _rule("good", [_cond("altitude", "maximum", "5000")]),
            _rule("bad", [_cond("velocity", "equals", "100")]),
        ]
        rules_json = json.dumps(rules)

        redis = MagicMock()
        engine = RulesEngine(redis)
        engine._areas_version = "a1"  # areas unchanged this cycle
        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": rules_json,
        }.get(key)

        reloaded = engine.reload_if_changed()

        assert reloaded is True
        assert [r["identifier"] for r in engine._rules] == ["good"]
        assert engine.last_error is not None
        assert "bad" in engine.last_error

    def test_genuine_area_failure_still_surfaces_after_rules_success(self):
        """A genuinely broken areas payload must still surface as an error,
        even when the rules reload in the same cycle succeeded cleanly (no
        pending rules summary to protect)."""
        rules_json = json.dumps([_rule("good", [_cond("altitude", "maximum", "5000")])])

        redis = MagicMock()
        engine = RulesEngine(redis)
        redis.get.side_effect = lambda key: {
            "config:rules:version": "v1",
            "config:areas:version": "a1",
            "config:rules": rules_json,
            "config:areas": "not valid json",
        }.get(key)

        engine.reload_if_changed()

        assert engine.last_error is not None
        assert "invalid JSON" in engine.last_error
        # The broken areas payload must not have been applied.
        assert engine.areas_version is None

    def test_areas_success_clears_prior_areas_owned_error(self):
        """A previously-set areas-owned error is still cleared normally by
        a later successful areas reload (only rules-owned errors are
        protected)."""
        engine = _bare_engine()
        engine.last_error = "Areas file contains invalid JSON"
        engine._last_error_owner = "areas"

        ok = engine.load_areas_json(json.dumps({"type": "FeatureCollection", "features": []}))

        assert ok is True
        assert engine.last_error is None


class TestPriorityTable:
    def test_priorities_are_unique(self):
        assert len(set(_PRIORITY.values())) == len(_PRIORITY)

    def test_covers_exactly_the_valid_condition_types(self):
        assert set(_PRIORITY) == set(_VALID_CONDITION_TYPES)
        for ctype in _PRIORITY:
            assert hasattr(RulesEngine, f"_eval_{ctype}"), ctype

    def test_area_is_last(self):
        assert max(_PRIORITY, key=_PRIORITY.get) == "area"
