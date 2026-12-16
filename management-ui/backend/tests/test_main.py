"""Tests for main.py. Redis is faked with an in-memory dict (FakeRedis)
rather than a MagicMock, since the CRUD endpoints are read-modify-write
and a static mock return value can't reflect POST/PUT/DELETE across a
later GET. main.py is loaded by file path since "management-ui" isn't a
valid package identifier.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
import redis as redis_lib
from fastapi.testclient import TestClient

_BACKEND_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location("management_ui_main", os.path.join(_BACKEND_DIR, "main.py"))
ui_main = importlib.util.module_from_spec(_spec)
sys.modules["management_ui_main"] = ui_main
_spec.loader.exec_module(ui_main)


def _deep_merge(base: dict, update: dict) -> None:
    for k, v in update.items():
        if isinstance(v, dict) and isinstance(base.get(k), dict):
            _deep_merge(base[k], v)
        else:
            base[k] = v


# Redis key prefix each RediSearch index covers, so the fake's search()
# can scan FakeRedis.store directly instead of a parallel index structure.
_FAKE_INDEX_PREFIXES = {
    "idx:aircraft:mictronics": "aircraft:mictronics:",
    "idx:aircraft:registry": "aircraft:registry:",
    "idx:airport": "airport:",
}


class _FakeDoc:
    def __init__(self, id: str):
        self.id = id


class _FakeSearchResult:
    def __init__(self, docs: list[_FakeDoc]):
        self.docs = docs


class _FakeFt:
    """Stand-in for redis.Redis.ft(index): supports the single-tag exact-
    match `@field:{value}` queries _search_one() issues (via scanning
    FakeRedis.store), plus info()/create_index() for lifespan()'s
    _ensure_search_index()."""

    def __init__(self, redis: "FakeRedis", index: str):
        self._redis = redis
        self._index = index

    def info(self):
        # Real redis-py raises a generic Exception when FT.INFO targets a
        # missing index; _ensure_search_index() relies on that.
        if self._index not in self._redis.indices:
            raise Exception(f"Unknown index name: {self._index}")
        return {}

    def create_index(self, fields, definition):
        self._redis.indices.add(self._index)
        self._redis.create_index_calls.append(self._index)

    def search(self, query):
        error = self._redis.search_errors.get(self._index)
        if error is not None:
            raise error
        match = re.match(r"@(\w+):\{(.+)\}$", query.query_string())
        field, raw_value = match.group(1), match.group(2)
        value = re.sub(r"\\(.)", r"\1", raw_value)  # undo _escape_tag's backslash-escaping
        prefix = _FAKE_INDEX_PREFIXES[self._index]
        matches = [
            _FakeDoc(key)
            for key, raw in self._redis.store.items()
            if key.startswith(prefix) and json.loads(raw).get(field) == value
        ]
        return _FakeSearchResult(matches[:1])


class _FakeJson:
    """Stand-in for redis.Redis.json(): operator:/airport: keys are real
    RedisJSON documents (a plain GET raises WRONGTYPE), so main.py reads
    them via .json().get() instead."""

    def __init__(self, redis: "FakeRedis"):
        self._redis = redis

    def get(self, key: str) -> dict | None:
        raw = self._redis.store.get(key)
        return json.loads(raw) if raw else None


class FakeRedis:
    """In-memory stand-in for redis.Redis's get/set/script_load/evalsha/
    ft().search. evalsha is special-cased per script body (only ever
    merge_aircraft.lua or route_airports.lua) rather than a real Lua
    interpreter."""

    def __init__(self):
        self.store: dict[str, str] = {}
        self.geo: dict[str, dict] = {}
        self.get_error: Exception | None = None
        self.set_error: Exception | None = None
        self._scripts: dict[str, str] = {}
        # Empty by default so lifespan() exercises create-if-missing;
        # search_errors lets a test force a specific index's search() to
        # raise, simulating a missing index despite lifespan()'s creation.
        self.indices: set[str] = set()
        self.create_index_calls: list[str] = []
        self.search_errors: dict[str, Exception] = {}

    def exists(self, key):
        return int(key in self.store)

    def get(self, key):
        if self.get_error:
            raise self.get_error
        return self.store.get(key)

    def mget(self, keys):
        if self.get_error:
            raise self.get_error
        return [self.store.get(k) for k in keys]

    def set(self, key, value, **kwargs):
        if self.set_error:
            raise self.set_error
        self.store[key] = value

    def pipeline(self, transaction=True):
        return _FakePipeline(self)

    def delete(self, *keys):
        for key in keys:
            self.store.pop(key, None)

    def sadd(self, key, *members):
        """No archive_search:* records exist in these tests -- just
        satisfies create_archive_search-style callers."""

    def srem(self, key, *members):
        pass

    def smembers(self, key):
        """Always empty -- just satisfies lifespan()'s startup
        reconciliation sweep."""
        return set()

    def json(self):
        return _FakeJson(self)

    def geoadd(self, key, values):
        self.geo.setdefault(key, {})
        for i in range(0, len(values), 3):
            self.geo[key][values[i + 2]] = (values[i], values[i + 1])

    def geosearch(self, name, longitude, latitude, radius, unit, sort, withdist):
        if self.get_error:
            raise self.get_error
        import math
        hits = []
        for member, (lon, lat) in self.geo.get(name, {}).items():
            p1, p2 = math.radians(latitude), math.radians(lat)
            a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon - longitude) / 2) ** 2
            dist = 6372.8 * 2 * math.asin(math.sqrt(a))
            if dist <= radius:
                hits.append((member, dist))
        return sorted(hits, key=lambda h: h[1])

    def script_load(self, script: str) -> str:
        sha = hashlib.sha1(script.encode()).hexdigest()
        self._scripts[sha] = script
        return sha

    def evalsha(self, sha: str, numkeys: int, *args):
        script = self._scripts[sha]
        if "aircraft:mictronics:" in script:
            return self._eval_merge_aircraft(args[0])
        if "route:" in script:
            return self._eval_route_airports(args[0])
        raise NotImplementedError("FakeRedis.evalsha: unrecognised script")

    def _eval_merge_aircraft(self, icao_hex: str) -> str | None:
        icao_hex = icao_hex.upper()
        raws = [
            self.store.get(f"aircraft:mictronics:{icao_hex}"),
            self.store.get(f"aircraft:registry:{icao_hex}"),
            self.store.get(f"aircraft:livery:{icao_hex}"),
        ]
        if not any(raws):
            return None
        result: dict = {}
        sources = []
        for raw in raws:
            if not raw:
                continue
            doc = json.loads(raw)
            source = doc.pop("source", None)
            if source:
                sources.append(source)
            _deep_merge(result, doc)
        if sources:
            result["data_sources"] = sources
        # Mirrors merge_aircraft.lua's flattening: promote fields nested
        # under `aircraft` to the top level, without overwriting existing keys.
        nested = result.pop("aircraft", None)
        if isinstance(nested, dict):
            for key, value in nested.items():
                result.setdefault(key, value)
        return json.dumps(result)

    def _eval_route_airports(self, ident: str) -> str:
        route_raw = self.store.get(f"route:{ident.upper()}")
        if not route_raw:
            return "[]"
        airports = []
        for code in route_raw.split("-"):
            raw = self.store.get(f"airport:{code.upper()}")
            if not raw:
                return "[]"
            airports.append(json.loads(raw))
        return json.dumps(airports)

    def ft(self, index: str) -> _FakeFt:
        return _FakeFt(self, index)


class _FakePipeline:
    """MULTI/EXEC stand-in: buffers SETs, applies all-or-none on execute(),
    matching the atomicity _redis_set_config_pair relies on."""

    def __init__(self, redis: "FakeRedis"):
        self._redis = redis
        self._ops: list[tuple[str, str]] = []

    def set(self, key, value, **kwargs):
        self._ops.append((key, value))
        return self

    def execute(self):
        if self._redis.set_error:
            raise self._redis.set_error
        for key, value in self._ops:
            self._redis.store[key] = value
        return [True] * len(self._ops)


@pytest.fixture
def fake_redis():
    return FakeRedis()


@pytest.fixture
def client(tmp_path, monkeypatch, fake_redis):
    _configure_env(tmp_path, monkeypatch)

    with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
        with TestClient(ui_main.app) as c:
            yield c


def _rule(identifier="test-rule", **overrides) -> dict:
    rule = {
        "name": "Test rule",
        "description": "",
        "identifier": identifier,
        "enabled": True,
        "conditions": [{"type": "altitude", "operator": "minimum", "value": "1000"}],
    }
    rule.update(overrides)
    return rule


def _area(identifier="LI", **overrides) -> dict:
    area = {
        "identifier": identifier,
        "name": "Long Island",
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]],
        },
        "locked": False,
    }
    area.update(overrides)
    return area


def _configure_env(tmp_path, monkeypatch, data_dir=None) -> None:
    """Shared by `client` and TestConfigBackup, which need DATA_DIR's
    content set before TestClient triggers lifespan()'s restore check."""
    for name, value in {
        "REDIS_HOST": "localhost",
        "REDIS_PORT": "6379",
        "REDIS_PASSWORD": "test-password",
        "S3_BUCKET": "test-bucket",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "x",
        "AWS_SECRET_ACCESS_KEY": "x",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("DATA_DIR", str(data_dir if data_dir is not None else tmp_path / "data"))


class TestListRules:
    def test_empty_returns_200_empty_array(self, client):
        resp = client.get("/api/rules")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_returns_stored_rules(self, client):
        client.post("/api/rules", json=_rule("r1"))
        resp = client.get("/api/rules")
        assert resp.status_code == 200
        assert [r["identifier"] for r in resp.json()] == ["r1"]

    def test_returns_500_on_redis_error(self, client, fake_redis):
        fake_redis.get_error = ui_main.redis_lib.RedisError("boom")
        resp = client.get("/api/rules")
        assert resp.status_code == 500


class TestGetRule:
    def test_found(self, client):
        client.post("/api/rules", json=_rule("r1"))
        resp = client.get("/api/rules/r1")
        assert resp.status_code == 200
        assert resp.json()["identifier"] == "r1"

    def test_not_found_404(self, client):
        resp = client.get("/api/rules/nope")
        assert resp.status_code == 404


class TestCreateRule:
    def test_valid_creates_201(self, client, fake_redis):
        resp = client.post("/api/rules", json=_rule("r1"))
        assert resp.status_code == 201
        assert resp.json()["identifier"] == "r1"

        # Stored/hashed body comes from Rule.model_dump(), which fills in
        # defaults the raw _rule() dict omits.
        expected_rules = [ui_main.Rule(**_rule("r1")).model_dump()]
        body = json.dumps(expected_rules)
        expected_version = ui_main.hashlib.sha256(body.encode()).hexdigest()
        assert json.loads(fake_redis.store[ui_main.config_rules_key()]) == expected_rules
        assert fake_redis.store[ui_main.config_rules_version_key()] == expected_version

    def test_duplicate_identifier_returns_409(self, client):
        client.post("/api/rules", json=_rule("dup"))
        resp = client.post("/api/rules", json=_rule("dup"))
        assert resp.status_code == 409

    def test_empty_conditions_returns_422(self, client):
        resp = client.post("/api/rules", json=_rule("bad", conditions=[]))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"] == ["body", "conditions"] for err in errors)

    def test_identifier_with_space_returns_422(self, client):
        resp = client.post("/api/rules", json=_rule("my rule"))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"] == ["body", "identifier"] for err in errors)

    def test_rejected_rule_does_not_persist(self, client):
        client.post("/api/rules", json=_rule("bad", conditions=[]))
        resp = client.get("/api/rules")
        assert resp.json() == []


class TestUpdateRule:
    def test_valid_update_returns_200(self, client):
        client.post("/api/rules", json=_rule("r1", name="Original"))
        resp = client.put("/api/rules/r1", json=_rule("r1", name="Updated"))
        assert resp.status_code == 200
        assert resp.json()["name"] == "Updated"

        get_resp = client.get("/api/rules/r1")
        assert get_resp.json()["name"] == "Updated"

    def test_not_found_returns_404(self, client):
        resp = client.put("/api/rules/nope", json=_rule("nope"))
        assert resp.status_code == 404

    def test_body_identifier_mismatch_returns_400(self, client):
        client.post("/api/rules", json=_rule("r1"))
        resp = client.put("/api/rules/r1", json=_rule("different"))
        assert resp.status_code == 400

    def test_invalid_update_returns_422_and_keeps_original(self, client):
        client.post("/api/rules", json=_rule("r1", name="Original"))
        resp = client.put("/api/rules/r1", json=_rule("r1", conditions=[]))
        assert resp.status_code == 422

        get_resp = client.get("/api/rules/r1")
        assert get_resp.json()["name"] == "Original"


class TestDeleteRule:
    def test_deletes_and_returns_204(self, client):
        client.post("/api/rules", json=_rule("r1"))
        resp = client.delete("/api/rules/r1")
        assert resp.status_code == 204
        assert client.get("/api/rules/r1").status_code == 404

    def test_not_found_returns_404(self, client):
        resp = client.delete("/api/rules/nope")
        assert resp.status_code == 404

    def test_deletes_trigger_count_keys(self, client, fake_redis):
        client.post("/api/rules", json=_rule("r1"))
        fake_redis.store[ui_main.rule_trigger_lifetime_key("r1")] = "42"
        today = datetime.now(timezone.utc).date().isoformat()
        fake_redis.store[ui_main.rule_trigger_day_key("r1", today)] = "3"

        client.delete("/api/rules/r1")

        assert ui_main.rule_trigger_lifetime_key("r1") not in fake_redis.store
        assert ui_main.rule_trigger_day_key("r1", today) not in fake_redis.store


class TestRuleTriggerCounts:
    def _seed_rule(self, client, fake_redis, identifier="r1"):
        client.post("/api/rules", json=_rule(identifier))

    def test_absent_keys_report_zero(self, client, fake_redis):
        self._seed_rule(client, fake_redis)
        rule = client.get("/api/rules/r1").json()
        assert rule["triggered_lifetime"] == 0
        assert rule["triggered_last_30_days"] == 0

    def test_lifetime_and_rolling_30_day_sum(self, client, fake_redis):
        self._seed_rule(client, fake_redis)
        today = datetime.now(timezone.utc).date()
        fake_redis.store[ui_main.rule_trigger_lifetime_key("r1")] = "1000"
        fake_redis.store[ui_main.rule_trigger_day_key("r1", today.isoformat())] = "5"
        fake_redis.store[
            ui_main.rule_trigger_day_key("r1", (today - timedelta(days=10)).isoformat())
        ] = "7"
        # 29 days ago is inside the window; 30+ days ago is not.
        fake_redis.store[
            ui_main.rule_trigger_day_key("r1", (today - timedelta(days=29)).isoformat())
        ] = "2"
        fake_redis.store[
            ui_main.rule_trigger_day_key("r1", (today - timedelta(days=45)).isoformat())
        ] = "999"

        rule = client.get("/api/rules/r1").json()
        assert rule["triggered_lifetime"] == 1000
        assert rule["triggered_last_30_days"] == 5 + 7 + 2

    def test_list_endpoint_includes_counts_per_rule(self, client, fake_redis):
        client.post("/api/rules", json=_rule("r1"))
        client.post("/api/rules", json=_rule("r2"))
        fake_redis.store[ui_main.rule_trigger_lifetime_key("r2")] = "8"

        by_id = {r["identifier"]: r for r in client.get("/api/rules").json()}
        assert by_id["r1"]["triggered_lifetime"] == 0
        assert by_id["r2"]["triggered_lifetime"] == 8

    def test_counts_are_response_only_not_accepted_on_create(self, client, fake_redis):
        body = _rule("r1")
        body["triggered_lifetime"] = 12345
        client.post("/api/rules", json=body)
        # Not persisted into config:rules.
        stored = json.loads(fake_redis.store[ui_main.config_rules_key()])
        assert "triggered_lifetime" not in stored[0]

    def test_redis_error_yields_zero_not_500(self, client, fake_redis):
        self._seed_rule(client, fake_redis)
        counts = ui_main._rule_trigger_counts(["r1"])  # direct: mget path only

        fake_redis.get_error = ui_main.redis_lib.RedisError("boom")
        assert ui_main._rule_trigger_counts(["r1"]) == {"r1": (0, 0)}
        assert counts == {"r1": (0, 0)}


class TestListAreas:
    def test_empty_returns_200_empty_array(self, client):
        resp = client.get("/api/areas")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_returns_flattened_areas(self, client):
        client.post("/api/areas", json=_area("LI"))
        resp = client.get("/api/areas")
        assert resp.status_code == 200
        assert resp.json() == [_area("LI")]


class TestGetArea:
    def test_found(self, client):
        client.post("/api/areas", json=_area("LI"))
        resp = client.get("/api/areas/LI")
        assert resp.status_code == 200
        assert resp.json()["identifier"] == "LI"

    def test_not_found_404(self, client):
        resp = client.get("/api/areas/nope")
        assert resp.status_code == 404


class TestCreateArea:
    def test_valid_creates_201(self, client, fake_redis):
        resp = client.post("/api/areas", json=_area("LI"))
        assert resp.status_code == 201
        assert resp.json()["identifier"] == "LI"
        assert ui_main.config_areas_key() in fake_redis.store

    def test_duplicate_identifier_returns_409(self, client):
        client.post("/api/areas", json=_area("LI"))
        resp = client.post("/api/areas", json=_area("LI"))
        assert resp.status_code == 409

    def test_identifier_with_space_returns_422(self, client):
        resp = client.post("/api/areas", json=_area("Long Island"))
        assert resp.status_code == 422

    def test_point_geometry_creates_201(self, client):
        # Point/LineString areas are valid -- only usable as an
        # `area` rule condition's value is restricted to Polygon.
        resp = client.post("/api/areas", json=_area(
            "SHREK2", geometry={"type": "Point", "coordinates": [0, 0]},
        ))
        assert resp.status_code == 201

    def test_linestring_geometry_creates_201(self, client):
        resp = client.post("/api/areas", json=_area(
            "ILS17L", geometry={"type": "LineString", "coordinates": [[0, 0], [1, 1]]},
        ))
        assert resp.status_code == 201

    def test_unknown_geometry_type_returns_422(self, client):
        resp = client.post("/api/areas", json=_area(
            "LI", geometry={"type": "MultiPolygon", "coordinates": []},
        ))
        assert resp.status_code == 422

    def test_self_intersecting_polygon_returns_400(self, client):
        # A bowtie ring: valid per Pydantic but rejected by shapely's
        # is_valid check in RulesEngine._load_areas.
        resp = client.post("/api/areas", json=_area("LI", geometry={
            "type": "Polygon",
            "coordinates": [[[0, 0], [1, 1], [1, 0], [0, 1], [0, 0]]],
        }))
        assert resp.status_code == 400

    def test_rejected_area_does_not_persist(self, client):
        client.post("/api/areas", json=_area("Long Island"))  # space in identifier
        resp = client.get("/api/areas")
        assert resp.json() == []


class TestUpdateArea:
    def test_valid_update_returns_200(self, client):
        client.post("/api/areas", json=_area("LI", name="Original"))
        resp = client.put("/api/areas/LI", json=_area("LI", name="Updated"))
        assert resp.status_code == 200
        assert resp.json()["name"] == "Updated"

    def test_not_found_returns_404(self, client):
        resp = client.put("/api/areas/nope", json=_area("nope"))
        assert resp.status_code == 404

    def test_body_identifier_mismatch_returns_400(self, client):
        client.post("/api/areas", json=_area("LI"))
        resp = client.put("/api/areas/LI", json=_area("different"))
        assert resp.status_code == 400


class TestAreaLocked:
    def test_defaults_to_false_when_omitted(self, client):
        area = _area("LI")
        del area["locked"]
        resp = client.post("/api/areas", json=area)
        assert resp.status_code == 201
        assert resp.json()["locked"] is False

    def test_create_with_locked_true(self, client):
        resp = client.post("/api/areas", json=_area("LI", locked=True))
        assert resp.status_code == 201
        assert resp.json()["locked"] is True

    def test_update_toggles_locked(self, client):
        client.post("/api/areas", json=_area("LI", locked=False))
        resp = client.put("/api/areas/LI", json=_area("LI", locked=True))
        assert resp.status_code == 200
        assert resp.json()["locked"] is True

        get_resp = client.get("/api/areas/LI")
        assert get_resp.json()["locked"] is True


class TestAreaStyle:
    """simplestyle-spec style properties, persisted via config:areas'
    GeoJSON FeatureCollection (_area_to_feature/_feature_to_area)."""

    def test_style_fields_round_trip_through_get(self, client):
        area = _area("LI", **{
            "fill": "#ff0000",
            "fill-opacity": 0.5,
            "stroke": "#00ff00",
            "stroke-width": 3,
            "stroke-opacity": 0.8,
        })
        resp = client.post("/api/areas", json=area)
        assert resp.status_code == 201
        assert resp.json()["fill"] == "#ff0000"
        assert resp.json()["fill-opacity"] == 0.5
        assert resp.json()["stroke-width"] == 3

        get_resp = client.get("/api/areas/LI")
        assert get_resp.json()["fill"] == "#ff0000"
        assert get_resp.json()["stroke"] == "#00ff00"
        assert get_resp.json()["stroke-opacity"] == 0.8

    def test_marker_style_round_trips_for_point_area(self, client):
        area = _area("PT", geometry={"type": "Point", "coordinates": [0, 0]}, **{
            "marker-color": "#123456",
            "marker-size": "large",
            "marker-symbol": "airport",
        })
        resp = client.post("/api/areas", json=area)
        assert resp.status_code == 201
        assert resp.json()["marker-color"] == "#123456"
        assert resp.json()["marker-size"] == "large"
        assert resp.json()["marker-symbol"] == "airport"

    def test_unset_style_fields_are_omitted_not_null(self, client):
        resp = client.post("/api/areas", json=_area("LI"))
        assert resp.status_code == 201
        for key in ("fill", "fill-opacity", "stroke", "stroke-width", "stroke-opacity", "marker-color", "marker-size", "marker-symbol"):
            assert key not in resp.json(), f"Unexpected key present with no value set: {key!r}"

        get_resp = client.get("/api/areas/LI")
        for key in ("fill", "fill-opacity", "stroke", "stroke-width", "stroke-opacity", "marker-color", "marker-size", "marker-symbol"):
            assert key not in get_resp.json()

    def test_invalid_marker_size_returns_422(self, client):
        resp = client.post("/api/areas", json=_area(
            "PT", geometry={"type": "Point", "coordinates": [0, 0]}, **{"marker-size": "huge"},
        ))
        assert resp.status_code == 422

    def test_update_changes_style(self, client):
        client.post("/api/areas", json=_area("LI", **{"stroke": "#111111"}))
        resp = client.put("/api/areas/LI", json=_area("LI", **{"stroke": "#222222"}))
        assert resp.status_code == 200
        assert resp.json()["stroke"] == "#222222"

    def test_update_clears_style_when_omitted(self, client):
        client.post("/api/areas", json=_area("LI", **{"stroke": "#111111"}))
        resp = client.put("/api/areas/LI", json=_area("LI"))
        assert resp.status_code == 200
        assert "stroke" not in resp.json()


class TestDeleteArea:
    def test_deletes_and_returns_204(self, client):
        client.post("/api/areas", json=_area("LI"))
        resp = client.delete("/api/areas/LI")
        assert resp.status_code == 204
        assert client.get("/api/areas/LI").status_code == 404

    def test_not_found_returns_404(self, client):
        resp = client.delete("/api/areas/nope")
        assert resp.status_code == 404

    def test_referenced_by_rule_returns_409_and_is_not_deleted(self, client):
        client.post("/api/areas", json=_area("LI"))
        rule = _rule("area-rule", conditions=[{"type": "area", "operator": "equals", "value": "LI"}])
        client.post("/api/rules", json=rule)

        resp = client.delete("/api/areas/LI")

        assert resp.status_code == 409
        assert "area-rule" in resp.json()["detail"]
        assert client.get("/api/areas/LI").status_code == 200

    def test_referenced_by_multiple_rules_names_all_of_them(self, client):
        client.post("/api/areas", json=_area("LI"))
        client.post("/api/rules", json=_rule(
            "area-rule-1", conditions=[{"type": "area", "operator": "equals", "value": "LI"}],
        ))
        client.post("/api/rules", json=_rule(
            "area-rule-2", conditions=[{"type": "area", "operator": "equals", "value": "LI"}],
        ))

        resp = client.delete("/api/areas/LI")

        assert resp.status_code == 409
        detail = resp.json()["detail"]
        assert "area-rule-1" in detail
        assert "area-rule-2" in detail

    def test_unreferenced_area_still_deletes_when_other_areas_are_in_use(self, client):
        client.post("/api/areas", json=_area("LI"))
        client.post("/api/areas", json=_area("OTHER", name="Other"))
        client.post("/api/rules", json=_rule(
            "area-rule", conditions=[{"type": "area", "operator": "equals", "value": "LI"}],
        ))

        resp = client.delete("/api/areas/OTHER")

        assert resp.status_code == 204
        assert client.get("/api/areas/OTHER").status_code == 404


class TestAreaConditionCrossValidation:
    def test_rule_referencing_existing_area_succeeds(self, client):
        client.post("/api/areas", json=_area("LI"))
        rule = _rule("area-rule", conditions=[{"type": "area", "operator": "equals", "value": "LI"}])
        resp = client.post("/api/rules", json=rule)
        assert resp.status_code == 201

    def test_rule_referencing_unknown_area_returns_400(self, client):
        rule = _rule("area-rule", conditions=[{"type": "area", "operator": "equals", "value": "NOWHERE"}])
        resp = client.post("/api/rules", json=rule)
        assert resp.status_code == 400
        assert "not found in areas config" in resp.json()["detail"]

    def test_rule_matches_area_by_identifier_not_name(self, client):
        # LI has name "Long Island" but identifier "LI" -- the area
        # condition must match "LI", not the display name.
        client.post("/api/areas", json=_area("LI", name="Long Island"))
        rule = _rule("area-rule", conditions=[
            {"type": "area", "operator": "equals", "value": "Long Island"},
        ])
        resp = client.post("/api/rules", json=rule)
        assert resp.status_code == 400


class TestConditionOperatorEnforcement:
    """Condition is a type-discriminated union: each type's `operator`
    Literal must be enforced by Pydantic at ingress, before RulesEngine."""

    # One operator invalid for that type, per CLAUDE.md's Conditions table.
    _INVALID_COMBINATIONS = [
        {"type": "altitude", "operator": "equals", "value": "1000"},
        {"type": "velocity", "operator": "equals", "value": "100"},
        {"type": "vertical_speed", "operator": "equals", "value": "100"},
        {"type": "date", "operator": "equals", "value": "2026-01-01"},
        {"type": "date", "operator": "in_list", "value": ["2026-01-01"]},
        {"type": "heading", "operator": "minimum", "value": "340,020"},
        {"type": "ident", "operator": "minimum", "value": "DAL2"},
        {"type": "squawk", "operator": "minimum", "value": "1200"},
        {"type": "military", "operator": "minimum", "value": "true"},
        {"type": "receiver_source", "operator": "in_list", "value": ["1090"]},
        {"type": "operator_airline_designator", "operator": "minimum", "value": "UAL"},
        {"type": "aircraft_type_designator", "operator": "minimum", "value": "B752"},
        {"type": "aircraft_registration", "operator": "minimum", "value": "N659DL"},
        {"type": "aircraft_icao_hex", "operator": "minimum", "value": "A8AE7F"},
        {"type": "wake_turbulence_category", "operator": "minimum", "value": "heavy"},
        {"type": "matched_rules", "operator": "equals", "value": ["r1"]},
        {"type": "aircraft_registration_country", "operator": "equals", "value": ["US"]},
        {"type": "aircraft_registration_country", "operator": "in_list", "value": []},
        {"type": "aircraft_registration_country", "operator": "in_list", "value": "US"},
        {"type": "aircraft_registration_country", "operator": "in_list", "value": ["USA"]},
        {"type": "aircraft_registration_country", "operator": "in_list", "value": ["US", "us"]},
        {"type": "area", "operator": "minimum", "value": "LI"},
    ]

    @pytest.mark.parametrize("condition", _INVALID_COMBINATIONS, ids=lambda c: f"{c['type']}-{c['operator']}")
    def test_invalid_operator_for_type_returns_422(self, client, condition):
        resp = client.post("/api/rules", json=_rule("bad", conditions=[condition]))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"][:2] == ["body", "conditions"] for err in errors)

    # The cheapest valid operator for each type, per the same table.
    _VALID_COMBINATIONS = [
        {"type": "altitude", "operator": "minimum", "value": "1000"},
        {"type": "velocity", "operator": "maximum", "value": "100"},
        {"type": "vertical_speed", "operator": "minimum", "value": "-100"},
        {"type": "date", "operator": "minimum", "value": "2026-01-01"},
        {"type": "heading", "operator": "equals", "value": "340,020"},
        {"type": "ident", "operator": "equals", "value": "DAL2"},
        {"type": "squawk", "operator": "equals", "value": "1200"},
        {"type": "military", "operator": "equals", "value": "true"},
        {"type": "receiver_source", "operator": "equals", "value": ["1090", "978"]},
        {"type": "operator_airline_designator", "operator": "equals", "value": "UAL"},
        {"type": "aircraft_type_designator", "operator": "equals", "value": "B752"},
        {"type": "aircraft_registration", "operator": "equals", "value": "N659DL"},
        {"type": "aircraft_icao_hex", "operator": "equals", "value": "A8AE7F"},
        {"type": "aircraft_powerplant_count", "operator": "equals", "value": "2"},
        {"type": "wake_turbulence_category", "operator": "equals", "value": "heavy"},
        {"type": "matched_rules", "operator": "in_list", "value": ["other-rule"]},
        {"type": "aircraft_registration_country", "operator": "not_in_list", "value": ["us", "GB"]},
        {"type": "area", "operator": "equals", "value": "LI"},
    ]

    @pytest.mark.parametrize("condition", _VALID_COMBINATIONS, ids=lambda c: f"{c['type']}-{c['operator']}")
    def test_valid_operator_for_type_returns_201(self, client, condition):
        client.post("/api/areas", json=_area("LI"))  # only needed by the 'area' case
        resp = client.post("/api/rules", json=_rule("ok", conditions=[condition]))
        assert resp.status_code == 201


class TestReceiverSourceCondition:
    """receiver_source's list value has constraints beyond a plain
    operator check: 1-2 elements, no duplicates, only 1090/978/EXTERNAL."""

    def test_empty_list_returns_422(self, client):
        cond = {"type": "receiver_source", "operator": "equals", "value": []}
        resp = client.post("/api/rules", json=_rule("bad", conditions=[cond]))
        assert resp.status_code == 422

    def test_three_values_rejected(self, client):
        cond = {"type": "receiver_source", "operator": "equals", "value": ["1090", "978", "EXTERNAL"]}
        resp = client.post("/api/rules", json=_rule("bad", conditions=[cond]))
        assert resp.status_code == 422

    def test_duplicate_values_rejected(self, client):
        cond = {"type": "receiver_source", "operator": "equals", "value": ["1090", "1090"]}
        resp = client.post("/api/rules", json=_rule("bad", conditions=[cond]))
        assert resp.status_code == 422

    def test_unknown_value_rejected(self, client):
        cond = {"type": "receiver_source", "operator": "equals", "value": ["4096"]}
        resp = client.post("/api/rules", json=_rule("bad", conditions=[cond]))
        assert resp.status_code == 422

    def test_single_value_accepted(self, client):
        cond = {"type": "receiver_source", "operator": "equals", "value": ["EXTERNAL"]}
        resp = client.post("/api/rules", json=_rule("ok", conditions=[cond]))
        assert resp.status_code == 201


class TestConfigBackup:
    """config:rules/config:areas have no automatic regeneration path;
    these cover file-backup-on-write and restore-on-missing-key to
    DATA_DIR, independent of Redis's own AOF."""

    def test_rule_save_writes_backup_file(self, client, tmp_path):
        client.post("/api/rules", json=_rule("r1"))
        backup_path = tmp_path / "data" / "rules-backup.json"
        assert backup_path.exists()
        assert json.loads(backup_path.read_text()) == [ui_main.Rule(**_rule("r1")).model_dump()]

    def test_area_save_writes_backup_file(self, client, tmp_path):
        client.post("/api/areas", json=_area("LI"))
        backup_path = tmp_path / "data" / "areas-backup.json"
        assert backup_path.exists()
        collection = json.loads(backup_path.read_text())
        assert collection["type"] == "FeatureCollection"
        assert collection["features"][0]["properties"]["identifier"] == "LI"

    def test_restores_rules_from_backup_when_redis_key_missing(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        rules = [ui_main.Rule(**_rule("r1")).model_dump()]
        (data_dir / "rules-backup.json").write_text(json.dumps(rules))
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app) as c:
                resp = c.get("/api/rules")
                assert resp.status_code == 200
                assert [r["identifier"] for r in resp.json()] == ["r1"]

        assert ui_main.config_rules_key() in fake_redis.store
        assert ui_main.config_rules_version_key() in fake_redis.store

    def test_restores_areas_from_backup_when_redis_key_missing(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        collection = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"identifier": "LI", "name": "Long Island"},
                "geometry": _area("LI")["geometry"],
            }],
        }
        (data_dir / "areas-backup.json").write_text(json.dumps(collection))
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app) as c:
                resp = c.get("/api/areas")
                assert resp.status_code == 200
                assert [a["identifier"] for a in resp.json()] == ["LI"]

        assert ui_main.config_areas_key() in fake_redis.store
        assert ui_main.config_areas_version_key() in fake_redis.store

    def test_does_not_restore_when_redis_key_already_present(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        # Backup names a different rule than Redis, so an incorrect restore
        # would show up in the response below.
        stale_rules = [ui_main.Rule(**_rule("stale-from-backup")).model_dump()]
        (data_dir / "rules-backup.json").write_text(json.dumps(stale_rules))
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        existing_rules = [ui_main.Rule(**_rule("already-in-redis")).model_dump()]
        existing_body = json.dumps(existing_rules)
        fake_redis.store[ui_main.config_rules_key()] = existing_body
        fake_redis.store[ui_main.config_rules_version_key()] = (
            ui_main.hashlib.sha256(existing_body.encode()).hexdigest()
        )

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app) as c:
                resp = c.get("/api/rules")
                assert [r["identifier"] for r in resp.json()] == ["already-in-redis"]

    def test_seeds_rules_backup_file_from_redis_when_file_missing(self, tmp_path, monkeypatch):
        # data_dir not created -- an upgrading deployment has Redis data
        # but never wrote a backup file.
        data_dir = tmp_path / "data"
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        existing_rules = [ui_main.Rule(**_rule("already-in-redis")).model_dump()]
        fake_redis.store[ui_main.config_rules_key()] = json.dumps(existing_rules)

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass

        backup_path = data_dir / "rules-backup.json"
        assert backup_path.exists()
        assert json.loads(backup_path.read_text()) == existing_rules

    def test_seeds_areas_backup_file_from_redis_when_file_missing(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        collection = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"identifier": "LI", "name": "Long Island"},
                "geometry": _area("LI")["geometry"],
            }],
        }
        fake_redis.store[ui_main.config_areas_key()] = json.dumps(collection)

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass

        backup_path = data_dir / "areas-backup.json"
        assert backup_path.exists()
        assert json.loads(backup_path.read_text()) == collection

    def test_does_not_overwrite_existing_backup_file_when_redis_has_data(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        stale_backup = [ui_main.Rule(**_rule("stale-backup")).model_dump()]
        (data_dir / "rules-backup.json").write_text(json.dumps(stale_backup))
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        existing_rules = [ui_main.Rule(**_rule("already-in-redis")).model_dump()]
        fake_redis.store[ui_main.config_rules_key()] = json.dumps(existing_rules)

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass

        # The pre-existing file is untouched -- seeding only fires when the
        # file is missing, never as an overwrite.
        assert json.loads((data_dir / "rules-backup.json").read_text()) == stale_backup

    def test_sets_missing_rules_version_key_from_existing_body(self, tmp_path, monkeypatch):
        """config:rules present but config:rules:version absent (pre-version
        deployment, partial restore): reconcile must compute and set it, or
        message processors never reload those rules."""
        data_dir = tmp_path / "data"
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        existing_rules = [ui_main.Rule(**_rule("already-in-redis")).model_dump()]
        body = json.dumps(existing_rules)
        fake_redis.store[ui_main.config_rules_key()] = body
        # config:rules:version deliberately NOT set

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass

        assert fake_redis.store[ui_main.config_rules_version_key()] == (
            ui_main.hashlib.sha256(body.encode()).hexdigest()
        )
        # Body itself untouched.
        assert fake_redis.store[ui_main.config_rules_key()] == body

    def test_sets_missing_areas_version_key_from_existing_body(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        collection = {
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "properties": {"identifier": "LI", "name": "Long Island"},
                "geometry": _area("LI")["geometry"],
            }],
        }
        body = json.dumps(collection)
        fake_redis.store[ui_main.config_areas_key()] = body

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass

        assert fake_redis.store[ui_main.config_areas_version_key()] == (
            ui_main.hashlib.sha256(body.encode()).hexdigest()
        )

    def test_existing_matching_version_key_left_alone(self, tmp_path, monkeypatch):
        """An existing config:rules:version is never recomputed or
        overwritten, even if it doesn't match sha256(body) -- reconcile
        only fills a *missing* key."""
        data_dir = tmp_path / "data"
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        body = json.dumps([ui_main.Rule(**_rule("r1")).model_dump()])
        fake_redis.store[ui_main.config_rules_key()] = body
        fake_redis.store[ui_main.config_rules_version_key()] = "pre-existing-value"

        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass

        assert fake_redis.store[ui_main.config_rules_version_key()] == "pre-existing-value"

    def test_rule_save_writes_body_and_version_atomically(self, client, fake_redis):
        """_save_rules_array must write config:rules + config:rules:version
        in one transaction -- never one without the other."""
        client.post("/api/rules", json=_rule("r1"))
        body = fake_redis.store[ui_main.config_rules_key()]
        assert fake_redis.store[ui_main.config_rules_version_key()] == (
            ui_main.hashlib.sha256(body.encode()).hexdigest()
        )

    def test_corrupt_backup_file_does_not_crash_startup(self, tmp_path, monkeypatch):
        data_dir = tmp_path / "data"
        data_dir.mkdir()
        (data_dir / "rules-backup.json").write_text("{not valid json")
        _configure_env(tmp_path, monkeypatch, data_dir=data_dir)

        fake_redis = FakeRedis()
        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app) as c:
                resp = c.get("/api/rules")
                assert resp.status_code == 200
                assert resp.json() == []

    def test_missing_backup_file_does_not_crash_startup(self, tmp_path, monkeypatch):
        # DATA_DIR itself doesn't even exist yet -- a fresh install.
        _configure_env(tmp_path, monkeypatch)

        fake_redis = FakeRedis()
        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app) as c:
                resp = c.get("/api/rules")
                assert resp.status_code == 200
                assert resp.json() == []


class TestConditionValueConstraints:
    """Numeric bounds and charset patterns on Condition.value, moved from
    UI-only checks into the backend as the source of truth."""

    _VALID = [
        {"type": "altitude", "operator": "minimum", "value": "0"},
        {"type": "altitude", "operator": "maximum", "value": "65000"},
        {"type": "velocity", "operator": "minimum", "value": "0"},
        {"type": "velocity", "operator": "maximum", "value": "1334"},
        {"type": "vertical_speed", "operator": "minimum", "value": "-10000"},
        {"type": "vertical_speed", "operator": "maximum", "value": "10000"},
        {"type": "aircraft_powerplant_count", "operator": "minimum", "value": "0"},
        {"type": "aircraft_powerplant_count", "operator": "maximum", "value": "99"},
        {"type": "squawk", "operator": "equals", "value": "1200"},
        {"type": "aircraft_icao_hex", "operator": "equals", "value": "A8AE7F"},
        {"type": "aircraft_icao_hex", "operator": "equals", "value": "a8ae7f"},
        {"type": "aircraft_registration", "operator": "equals", "value": "N659DL"},
        {"type": "aircraft_registration", "operator": "equals", "value": "RA-12345"},
    ]

    @pytest.mark.parametrize("condition", _VALID, ids=lambda c: f"{c['type']}-{c['value']}")
    def test_valid_value_returns_201(self, client, condition):
        resp = client.post("/api/rules", json=_rule("ok", conditions=[condition]))
        assert resp.status_code == 201

    _INVALID = [
        {"type": "altitude", "operator": "minimum", "value": "-1"},
        {"type": "altitude", "operator": "maximum", "value": "65001"},
        {"type": "altitude", "operator": "minimum", "value": "not-a-number"},
        {"type": "velocity", "operator": "maximum", "value": "1335"},
        {"type": "vertical_speed", "operator": "minimum", "value": "-10001"},
        {"type": "vertical_speed", "operator": "maximum", "value": "10001"},
        {"type": "aircraft_powerplant_count", "operator": "minimum", "value": "-1"},
        {"type": "aircraft_powerplant_count", "operator": "maximum", "value": "100"},
        {"type": "squawk", "operator": "equals", "value": "0589"},  # 8 isn't octal
        {"type": "squawk", "operator": "equals", "value": "120"},  # too short
        {"type": "squawk", "operator": "equals", "value": "12000"},  # too long
        {"type": "aircraft_icao_hex", "operator": "equals", "value": "GGGGGG"},
        {"type": "aircraft_icao_hex", "operator": "equals", "value": "A8AE7"},  # too short
        {"type": "aircraft_registration", "operator": "equals", "value": "-N659DL"},
        {"type": "aircraft_registration", "operator": "equals", "value": "N659DL-"},
        {"type": "aircraft_registration", "operator": "equals", "value": "N"},  # too short
    ]

    @pytest.mark.parametrize("condition", _INVALID, ids=lambda c: f"{c['type']}-{c['value']}")
    def test_invalid_value_returns_422(self, client, condition):
        resp = client.post("/api/rules", json=_rule("bad", conditions=[condition]))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"][:2] == ["body", "conditions"] for err in errors)


class TestRuleFieldLengths:
    def test_name_at_max_length_returns_201(self, client):
        resp = client.post("/api/rules", json=_rule("ok", name="x" * 64))
        assert resp.status_code == 201

    def test_name_over_max_length_returns_422(self, client):
        resp = client.post("/api/rules", json=_rule("bad", name="x" * 65))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"] == ["body", "name"] for err in errors)

    def test_identifier_at_max_length_returns_201(self, client):
        resp = client.post("/api/rules", json=_rule("i" * 64))
        assert resp.status_code == 201

    def test_identifier_over_max_length_returns_422(self, client):
        resp = client.post("/api/rules", json=_rule("i" * 65))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"] == ["body", "identifier"] for err in errors)

    def test_description_at_max_length_returns_201(self, client):
        resp = client.post("/api/rules", json=_rule("ok", description="x" * 2000))
        assert resp.status_code == 201

    def test_description_over_max_length_returns_422(self, client):
        resp = client.post("/api/rules", json=_rule("bad", description="x" * 2001))
        assert resp.status_code == 422
        errors = resp.json()["detail"]
        assert any(err["loc"] == ["body", "description"] for err in errors)


# ---------------------------------------------------------------------------
# Reference-data lookup (aircraft/operator/airport/route)
# ---------------------------------------------------------------------------

class TestAircraftLookup:
    def test_hex_hit_returns_merged_flattened_record(self, client, fake_redis):
        fake_redis.store["aircraft:mictronics:A8AE7F"] = json.dumps({
            "icao_hex": "A8AE7F",
            "registration": "N659DL",
            "military": False,
            "source": "mictronics",
            "aircraft": {
                "type_designator": "B752",
                "manufacturer": "Boeing",
            },
        })
        resp = client.get("/api/aircraft", params={"icao_hex": "A8AE7F"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["icao_hex"] == "A8AE7F"
        assert body["registration"] == "N659DL"
        assert body["type_designator"] == "B752"
        assert body["data_sources"] == ["mictronics"]

    def test_hex_merges_registry_over_mictronics(self, client, fake_redis):
        fake_redis.store["aircraft:mictronics:A8AE7F"] = json.dumps({
            "icao_hex": "A8AE7F", "registration": "N659DL", "military": False, "source": "mictronics",
        })
        fake_redis.store["aircraft:registry:A8AE7F"] = json.dumps({
            "icao_hex": "A8AE7F", "registration": "N659DL", "military": False,
            "source": "us-faa-registry",
            "aircraft": {"serial_number": "12345", "manufactured_date": "2005-01-01"},
        })
        resp = client.get("/api/aircraft", params={"icao_hex": "A8AE7F"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["serial_number"] == "12345"
        assert body["manufactured_date"] == "2005-01-01"
        assert body["data_sources"] == ["mictronics", "us-faa-registry"]

    def test_hex_survives_type_category_seats_manufacturer_model_registrant(self, client, fake_redis):
        """Registry-only fields, including the top-level (not aircraft-
        nested) registrant sub-object, must survive merge_aircraft.lua's
        merge and its nested-aircraft flattening."""
        fake_redis.store["aircraft:mictronics:A8AE7F"] = json.dumps({
            "icao_hex": "A8AE7F", "registration": "N659DL", "military": False, "source": "mictronics",
        })
        fake_redis.store["aircraft:registry:A8AE7F"] = json.dumps({
            "icao_hex": "A8AE7F", "registration": "N659DL", "military": False,
            "source": "us-faa-registry",
            "aircraft": {
                "type": "Airplane",
                "category": "Land",
                "seats": 189,
                "manufacturer_model": "BOEING 767-332ER",
                "description_code": "L2J",
            },
            "registrant": {
                "names": ["Delta Air Lines Inc"],
                "street": ["1030 Delta Blvd"],
                "city": "Atlanta",
                "administrative_area": "GA",
                "postal_code": "30354",
                "country": "US",
                "type": "Corporation",
            },
        })
        resp = client.get("/api/aircraft", params={"icao_hex": "A8AE7F"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["type"] == "Airplane"
        assert body["category"] == "Land"
        assert body["seats"] == 189
        assert body["manufacturer_model"] == "BOEING 767-332ER"
        assert body["description_code"] == "L2J"
        assert body["registrant"] == {
            "names": ["Delta Air Lines Inc"],
            "street": ["1030 Delta Blvd"],
            "city": "Atlanta",
            "administrative_area": "GA",
            "postal_code": "30354",
            "country": "US",
            "type": "Corporation",
        }

    def test_hex_miss_returns_404(self, client):
        resp = client.get("/api/aircraft", params={"icao_hex": "FFFFFF"})
        assert resp.status_code == 404

    def test_registration_hit_via_mictronics(self, client, fake_redis):
        fake_redis.store["aircraft:mictronics:A8AE7F"] = json.dumps({
            "icao_hex": "A8AE7F", "registration": "N659DL", "military": False, "source": "mictronics",
        })
        resp = client.get("/api/aircraft", params={"registration": "N659DL"})
        assert resp.status_code == 200
        assert resp.json()["icao_hex"] == "A8AE7F"

    def test_registration_hit_via_registry_when_not_in_mictronics(self, client, fake_redis):
        fake_redis.store["aircraft:registry:ABC123"] = json.dumps({
            "icao_hex": "ABC123", "registration": "N12345", "military": False, "source": "us-faa-registry",
        })
        resp = client.get("/api/aircraft", params={"registration": "N12345"})
        assert resp.status_code == 200
        assert resp.json()["icao_hex"] == "ABC123"

    def test_registration_miss_returns_404(self, client):
        resp = client.get("/api/aircraft", params={"registration": "UNKNOWN"})
        assert resp.status_code == 404

    def test_both_params_returns_422(self, client):
        resp = client.get("/api/aircraft", params={"icao_hex": "A8AE7F", "registration": "N659DL"})
        assert resp.status_code == 422

    def test_neither_param_returns_422(self, client):
        resp = client.get("/api/aircraft")
        assert resp.status_code == 422


class TestOperatorLookup:
    def test_hit(self, client, fake_redis):
        fake_redis.store["operator:DAL"] = json.dumps({"airline_designator": "DAL", "name": "Delta Air Lines"})
        resp = client.get("/api/operators/DAL")
        assert resp.status_code == 200
        assert resp.json()["name"] == "Delta Air Lines"

    def test_miss_returns_404(self, client):
        resp = client.get("/api/operators/ZZZ")
        assert resp.status_code == 404


def _seed_metar(fake_redis, icao, lon, lat, with_airport=True, **fields):
    fake_redis.geoadd("metar:stations", (lon, lat, icao))
    fake_redis.store[f"metar:{icao}"] = json.dumps(
        {"station_id": icao, "lat": lat, "lon": lon, "flight_category": "VFR", "raw": f"{icao} RAW", **fields}
    )
    if with_airport:
        fake_redis.store[f"airport:{icao}"] = json.dumps(
            {"icao_code": icao, "iata_code": icao[1:], "name": f"{icao} Intl", "city": "City"}
        )


class TestMetar:
    def test_radius_filter_and_nearest_first(self, client, fake_redis):
        _seed_metar(fake_redis, "KJFK", -73.78, 40.64)
        _seed_metar(fake_redis, "KEWR", -74.17, 40.69)
        _seed_metar(fake_redis, "KLAX", -118.41, 33.94)
        resp = client.get("/api/metar", params={"lat": 40.64, "lon": -73.78, "radius_nm": 100})
        assert resp.status_code == 200
        assert [s["icao_code"] for s in resp.json()] == ["KJFK", "KEWR"]
        assert resp.json()[0]["distance_nm"] < resp.json()[1]["distance_nm"]

    def test_default_radius_is_200_nm(self, client, fake_redis):
        _seed_metar(fake_redis, "KNEAR", 3.0, 0.0)
        _seed_metar(fake_redis, "KFAR", 3.7, 0.0)
        default = client.get("/api/metar", params={"lat": 0, "lon": 0}).json()
        assert [s["icao_code"] for s in default] == ["KNEAR"]
        wide = client.get("/api/metar", params={"lat": 0, "lon": 0, "radius_nm": 250}).json()
        assert [s["icao_code"] for s in wide] == ["KNEAR", "KFAR"]

    def test_merge_matches_airport_endpoint(self, client, fake_redis):
        _seed_metar(fake_redis, "KJFK", -73.78, 40.64)
        station = client.get("/api/metar", params={"lat": 40.64, "lon": -73.78}).json()[0]
        airport = client.get("/api/airports/KJFK").json()
        for key in ("icao_code", "iata_code", "name", "city"):
            assert station[key] == airport[key]
        assert station["metar"] == airport["metar"]
        assert station["metar"]["raw"] == "KJFK RAW"

    def test_station_without_airport_record(self, client, fake_redis):
        _seed_metar(fake_redis, "KXYZ", -73.78, 40.64, with_airport=False)
        station = client.get("/api/metar", params={"lat": 40.64, "lon": -73.78}).json()[0]
        assert station["icao_code"] == "KXYZ"
        assert "name" not in station
        assert station["metar"]["station_id"] == "KXYZ"

    def test_expired_report_absent(self, client, fake_redis):
        _seed_metar(fake_redis, "KJFK", -73.78, 40.64)
        del fake_redis.store["metar:KJFK"]
        assert client.get("/api/metar", params={"lat": 40.64, "lon": -73.78}).json() == []
        assert "metar" not in client.get("/api/airports/KJFK").json()

    def test_airport_without_report_omits_metar(self, client, fake_redis):
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK"})
        assert "metar" not in client.get("/api/airports/KJFK").json()

    def _seed_quincy(self, fake_redis):
        fake_redis.store["airport:2J9"] = json.dumps({"icao_code": "2J9", "name": "Quincy Municipal Airport"})
        _seed_metar(fake_redis, "2J9", -84.55, 30.59, with_airport=False, raw="K2J9 RAW")

    def test_local_code_lookup_attaches_metar(self, client, fake_redis):
        self._seed_quincy(fake_redis)
        body = client.get("/api/airports/2J9").json()
        assert body["name"] == "Quincy Municipal Airport"
        assert body["metar"]["raw"] == "K2J9 RAW"

    def test_k_prefixed_code_is_not_found(self, client, fake_redis):
        self._seed_quincy(fake_redis)
        assert client.get("/api/airports/K2J9").status_code == 404

    def test_iata_match_wins_over_local_code(self, client, fake_redis):
        fake_redis.store["airport:AGI"] = json.dumps({"icao_code": "AGI", "name": "Local"})
        fake_redis.store["airport:KXYZ"] = json.dumps({"icao_code": "KXYZ", "iata_code": "AGI", "name": "IATA"})
        assert client.get("/api/airports/AGI").json()["icao_code"] == "KXYZ"

    def test_alias_lookup_returns_airport_with_metar(self, client, fake_redis):
        fake_redis.store["airport:Z13"] = json.dumps({"icao_code": "Z13", "name": "Akiachak Airport"})
        fake_redis.store["airport_alias:PFZK"] = "Z13"
        _seed_metar(fake_redis, "Z13", -161.43, 60.90, with_airport=False, raw="PFZK RAW")
        body = client.get("/api/airports/PFZK").json()
        assert body["name"] == "Akiachak Airport"
        assert body["metar"]["raw"] == "PFZK RAW"

    def test_local_code_alias_returns_airport_with_metar(self, client, fake_redis):
        fake_redis.store["airport:KATL"] = json.dumps({"icao_code": "KATL", "name": "Hartsfield Jackson"})
        fake_redis.store["airport_alias:ATL"] = "KATL"
        _seed_metar(fake_redis, "KATL", -84.43, 33.64, with_airport=False, raw="KATL RAW")
        body = client.get("/api/airports/ATL").json()
        assert body["icao_code"] == "KATL"
        assert body["metar"]["raw"] == "KATL RAW"

    def test_direct_match_beats_alias(self, client, fake_redis):
        fake_redis.store["airport:PFZK"] = json.dumps({"icao_code": "PFZK", "name": "Direct"})
        fake_redis.store["airport:Z13"] = json.dumps({"icao_code": "Z13", "name": "Akiachak Airport"})
        fake_redis.store["airport_alias:PFZK"] = "Z13"
        assert client.get("/api/airports/PFZK").json()["name"] == "Direct"

    def test_three_char_alias_fallback_after_iata_and_direct(self, client, fake_redis):
        fake_redis.store["airport:Z13"] = json.dumps({"icao_code": "Z13", "name": "Akiachak Airport"})
        fake_redis.store["airport_alias:ABC"] = "Z13"
        assert client.get("/api/airports/ABC").json()["icao_code"] == "Z13"

    def test_alias_to_missing_airport_is_404(self, client, fake_redis):
        fake_redis.store["airport_alias:PFZK"] = "Z13"
        assert client.get("/api/airports/PFZK").status_code == 404

    def test_metar_merges_local_code_airport(self, client, fake_redis):
        self._seed_quincy(fake_redis)
        station = client.get("/api/metar", params={"lat": 30.59, "lon": -84.55}).json()[0]
        assert station["icao_code"] == "2J9"
        assert station["name"] == "Quincy Municipal Airport"
        assert station["metar"]["station_id"] == "2J9"

    @pytest.mark.parametrize("params", [
        {"lat": 91, "lon": 0},
        {"lat": -91, "lon": 0},
        {"lat": 0, "lon": 181},
        {"lat": 0, "lon": -181},
        {"lat": 0, "lon": 0, "radius_nm": 0},
        {"lat": 0, "lon": 0, "radius_nm": -5},
        {"lat": 0, "lon": 0, "radius_nm": 251},
        {"lat": 0},
        {"lat": "x", "lon": 0},
    ])
    def test_validation_rejected(self, client, params):
        assert client.get("/api/metar", params=params).status_code == 422

    def test_radius_at_ceiling_accepted(self, client):
        assert client.get("/api/metar", params={"lat": 0, "lon": 0, "radius_nm": 250}).status_code == 200

    def test_redis_error(self, client, fake_redis):
        fake_redis.get_error = ui_main.redis_lib.RedisError("boom")
        assert client.get("/api/metar", params={"lat": 0, "lon": 0}).status_code == 500


class TestAirportLookup:
    def test_icao_hit(self, client, fake_redis):
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "John F Kennedy Intl"})
        resp = client.get("/api/airports/KJFK")
        assert resp.status_code == 200
        assert resp.json()["name"] == "John F Kennedy Intl"

    def test_iata_hit(self, client, fake_redis):
        fake_redis.store["airport:KJFK"] = json.dumps({
            "icao_code": "KJFK", "iata_code": "JFK", "name": "John F Kennedy Intl",
        })
        resp = client.get("/api/airports/JFK")
        assert resp.status_code == 200
        assert resp.json()["icao_code"] == "KJFK"

    def test_miss_returns_404(self, client):
        resp = client.get("/api/airports/ZZZZ")
        assert resp.status_code == 404

    def test_invalid_length_returns_404_not_400(self, client):
        # Neither a 3-char IATA nor a 4-char ICAO code can ever match --
        # treated the same as any other miss (see main.py's get_airport).
        resp = client.get("/api/airports/ZZ")
        assert resp.status_code == 404


class TestRouteLookup:
    def test_hit_returns_origin_destination_and_stops(self, client, fake_redis):
        fake_redis.store["route:AAL15"] = "KMIA-KJFK-KMIA"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        resp = client.get("/api/routes/AAL15")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ident"] == "AAL15"
        assert body["origin"]["icao_code"] == "KMIA"
        assert body["destination"]["icao_code"] == "KMIA"
        assert len(body["stops"]) == 3
        assert body["stops"][1]["icao_code"] == "KJFK"

    def test_ident_echoed_uppercased_regardless_of_request_case(self, client, fake_redis):
        fake_redis.store["route:AAL15"] = "KMIA-KJFK"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        resp = client.get("/api/routes/aal15")
        assert resp.status_code == 200
        assert resp.json()["ident"] == "AAL15"

    def test_zero_padded_query_resolves_unpadded_stored_route(self, client, fake_redis):
        fake_redis.store["route:AFR96"] = "LFPG-KJFK"
        fake_redis.store["airport:LFPG"] = json.dumps({"icao_code": "LFPG", "name": "Charles de Gaulle"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        resp = client.get("/api/routes/AFR096")
        assert resp.status_code == 200
        body = resp.json()
        assert body["origin"]["icao_code"] == "LFPG"
        assert body["destination"]["icao_code"] == "KJFK"

    def test_suffix_lettered_ident_normalized_both_directions(self, client, fake_redis):
        fake_redis.store["route:VIR96K"] = "EGLL-KJFK"
        fake_redis.store["airport:EGLL"] = json.dumps({"icao_code": "EGLL", "name": "Heathrow"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        assert client.get("/api/routes/VIR096K").status_code == 200
        assert client.get("/api/routes/vir96k").status_code == 200

    def test_no_route_returns_404(self, client):
        resp = client.get("/api/routes/UNKNOWN1")
        assert resp.status_code == 404

    def test_partial_route_missing_airport_returns_404(self, client, fake_redis):
        fake_redis.store["route:AAL16"] = "KMIA-UNKNOWN"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        resp = client.get("/api/routes/AAL16")
        assert resp.status_code == 404

    def test_operator_resolved_from_ident_prefix(self, client, fake_redis):
        fake_redis.store["route:AAL15"] = "KMIA-KJFK"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        fake_redis.store["operator:AAL"] = json.dumps(
            {"airline_designator": "AAL", "name": "American Airlines", "callsign": "AMERICAN"}
        )
        resp = client.get("/api/routes/AAL15")
        assert resp.status_code == 200
        assert resp.json()["operator"] == {
            "airline_designator": "AAL",
            "name": "American Airlines",
            "callsign": "AMERICAN",
        }

    def test_missing_operator_omitted_not_fatal(self, client, fake_redis):
        fake_redis.store["route:AAL15"] = "KMIA-KJFK"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        resp = client.get("/api/routes/AAL15")
        assert resp.status_code == 200
        assert resp.json()["operator"] is None

    def test_short_ident_prefix_omits_operator(self, client, fake_redis):
        fake_redis.store["route:N12345"] = "KMIA-KJFK"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        fake_redis.store["operator:N"] = json.dumps({"airline_designator": "N", "name": "Not A Real Operator"})
        resp = client.get("/api/routes/N12345")
        assert resp.status_code == 200
        assert resp.json()["operator"] is None

    def test_unknown_route_falls_back_to_operator(self, client, fake_redis):
        fake_redis.store["operator:LXJ"] = json.dumps(
            {"airline_designator": "LXJ", "name": "FlexJet", "callsign": "FLEXJET", "country": "US"}
        )
        resp = client.get("/api/routes/LXJ551")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ident"] == "LXJ551"
        assert body["operator"]["name"] == "FlexJet"
        assert "origin" not in body or body["origin"] is None
        assert "destination" not in body or body["destination"] is None
        assert body.get("stops") in (None, [])

    def test_unknown_route_and_unresolvable_operator_still_404s(self, client, fake_redis):
        resp = client.get("/api/routes/LXJ551A")
        assert resp.status_code == 404

    def test_known_route_unaffected_by_operator_fallback(self, client, fake_redis):
        fake_redis.store["route:AAL15"] = "KMIA-KJFK"
        fake_redis.store["airport:KMIA"] = json.dumps({"icao_code": "KMIA", "name": "Miami Intl"})
        fake_redis.store["airport:KJFK"] = json.dumps({"icao_code": "KJFK", "name": "JFK Intl"})
        fake_redis.store["operator:AAL"] = json.dumps({"airline_designator": "AAL", "name": "American Airlines"})
        resp = client.get("/api/routes/AAL15")
        assert resp.status_code == 200
        body = resp.json()
        assert body["origin"]["icao_code"] == "KMIA"
        assert body["destination"]["icao_code"] == "KJFK"
        assert len(body["stops"]) == 2
        assert body["operator"]["name"] == "American Airlines"

    def test_no_hyphen_registration_shape_never_triggers_operator_fallback(self, client, fake_redis):
        # N659DL is a bare registration, not a flight ident -- must not
        # fall back to an operator lookup.
        fake_redis.store["operator:N"] = json.dumps({"airline_designator": "N", "name": "Not A Real Operator"})
        resp = client.get("/api/routes/N659DL")
        assert resp.status_code == 404

    def test_no_hyphen_registration_shape_hl_prefix_never_triggers_operator_fallback(self, client, fake_redis):
        fake_redis.store["operator:HL"] = json.dumps({"airline_designator": "HL", "name": "Not A Real Operator"})
        resp = client.get("/api/routes/HL7404")
        assert resp.status_code == 404


class TestSearchIndexBootstrap:
    """#934: management-ui must proactively create all three RediSearch
    indices at startup, and _search_one() must turn a "no such index"
    error into a friendly message rather than a raw 500."""

    def test_lifespan_creates_all_three_indices_when_missing(self, client, fake_redis):
        # fake_redis.indices starts empty, so lifespan() must create all three.
        assert fake_redis.indices == {
            ui_main.AIRCRAFT_MICTRONICS_SEARCH_INDEX,
            ui_main.AIRCRAFT_REGISTRY_SEARCH_INDEX,
            ui_main.AIRPORT_SEARCH_INDEX,
        }

    def test_lifespan_does_not_recreate_an_already_existing_index(self, tmp_path, monkeypatch):
        fake_redis = FakeRedis()
        fake_redis.indices.add(ui_main.AIRCRAFT_MICTRONICS_SEARCH_INDEX)
        _configure_env(tmp_path, monkeypatch)
        with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
            with TestClient(ui_main.app):
                pass
        assert ui_main.AIRCRAFT_MICTRONICS_SEARCH_INDEX not in fake_redis.create_index_calls
        assert ui_main.AIRCRAFT_REGISTRY_SEARCH_INDEX in fake_redis.create_index_calls
        assert ui_main.AIRPORT_SEARCH_INDEX in fake_redis.create_index_calls

    def test_search_one_friendly_error_for_mictronics_index(self, client, fake_redis):
        fake_redis.search_errors[ui_main.AIRCRAFT_MICTRONICS_SEARCH_INDEX] = ui_main.redis_lib.ResponseError(
            f"No such index {ui_main.AIRCRAFT_MICTRONICS_SEARCH_INDEX}"
        )
        resp = client.get("/api/aircraft", params={"registration": "N659DL"})
        assert resp.status_code != 500
        detail = resp.json()["detail"]
        assert "No such index" not in detail
        assert "does not exist yet" in detail

    def test_search_one_friendly_error_for_registry_index(self, client, fake_redis):
        # Registry index is only queried as the fallback; its error must
        # still be caught and turned friendly.
        fake_redis.search_errors[ui_main.AIRCRAFT_REGISTRY_SEARCH_INDEX] = ui_main.redis_lib.ResponseError(
            f"No such index {ui_main.AIRCRAFT_REGISTRY_SEARCH_INDEX}"
        )
        resp = client.get("/api/aircraft", params={"registration": "N12345"})
        assert resp.status_code != 500
        detail = resp.json()["detail"]
        assert "No such index" not in detail
        assert "does not exist yet" in detail

    def test_search_one_friendly_error_for_airport_index(self, client, fake_redis):
        fake_redis.search_errors[ui_main.AIRPORT_SEARCH_INDEX] = ui_main.redis_lib.ResponseError(
            f"No such index {ui_main.AIRPORT_SEARCH_INDEX}"
        )
        resp = client.get("/api/airports/JFK")
        assert resp.status_code != 500
        detail = resp.json()["detail"]
        assert "No such index" not in detail
        assert "does not exist yet" in detail

    def test_search_one_still_returns_500_for_a_genuine_redis_error(self, client, fake_redis):
        # Only the specific "no such index" text gets friendlier treatment.
        fake_redis.search_errors[ui_main.AIRCRAFT_MICTRONICS_SEARCH_INDEX] = ui_main.redis_lib.RedisError(
            "connection refused"
        )
        resp = client.get("/api/aircraft", params={"registration": "N659DL"})
        assert resp.status_code == 500
        assert "connection refused" in resp.json()["detail"]


class TestMqttPresence:
    """The backend's minimal MQTT presence (shared/mqtt_presence.py):
    Home Assistant discovery + version + start time, published once per
    broker connect. Optional -- nothing happens without MQTT_HOST."""

    def test_no_client_created_when_mqtt_host_unset(self, client):
        # The `client` fixture configures no MQTT_* environment.
        assert ui_main._mqtt_presence is not None
        assert ui_main._mqtt_presence.enabled is False
        assert ui_main._mqtt_presence._client is None

    def test_presence_constructed_started_and_stopped_when_configured(
        self, tmp_path, monkeypatch, fake_redis
    ):
        _configure_env(tmp_path, monkeypatch)
        monkeypatch.setenv("MQTT_HOST", "broker.example")
        fake_presence = MagicMock()
        with patch.object(ui_main, "MqttPresence", return_value=fake_presence) as mp:
            with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
                with TestClient(ui_main.app):
                    fake_presence.start.assert_called_once()
        kwargs = mp.call_args.kwargs
        assert kwargs["component"] == "management-ui"
        assert kwargs["device_identifier"] == "SkyFollower_management-ui"
        fake_presence.stop.assert_called_once()

    def test_discovery_started_at_version_published_retained_on_connect(
        self, tmp_path, monkeypatch, fake_redis
    ):
        _configure_env(tmp_path, monkeypatch)
        monkeypatch.setenv("MQTT_HOST", "broker.example")
        monkeypatch.setenv("VERSION", "2026.09.09")
        fake_client = MagicMock()
        with patch("shared.mqtt_presence.build_mqtt_client", return_value=fake_client) as bmc:
            with patch.object(ui_main.redis_lib, "Redis", return_value=fake_redis):
                with TestClient(ui_main.app):
                    ui_main._mqtt_presence._on_connect(fake_client, None, None, 0, None)
                    # Capture before the lifespan shutdown publishes OFFLINE.
                    on_connect_pubs = list(fake_client.publish.call_args_list)

        # LWT registered on the status topic.
        assert bmc.call_args.kwargs["will_topic"] == "SkyFollower/management-ui/status"
        retained = {
            c.args[0]: c.args[1] for c in on_connect_pubs if c.kwargs.get("retain") is True
        }
        assert retained["SkyFollower/management-ui/status"] == "ONLINE"
        assert retained["SkyFollower/management-ui/statistic/version"] == "2026.09.09"
        assert "SkyFollower/management-ui/statistic/started_at" in retained
        assert "homeassistant/sensor/SkyFollower_management-ui_started_at/config" in retained


class TestWaitForRedis:
    class _Redis:
        def __init__(self, *errors):
            self.errors = list(errors)
            self.calls = 0

        def exists(self, key):
            self.calls += 1
            if self.errors:
                raise self.errors.pop(0)
            return 0

    def test_retries_while_redis_is_loading_or_unreachable(self):
        r = self._Redis(
            redis_lib.exceptions.BusyLoadingError("loading"),
            redis_lib.exceptions.ConnectionError("refused"),
            redis_lib.exceptions.TimeoutError("timeout"),
        )
        ui_main._wait_for_redis(r, retry_seconds=0)
        assert r.calls == 4

    def test_authentication_failure_is_not_retried(self):
        r = self._Redis(redis_lib.exceptions.AuthenticationError("bad password"))
        with pytest.raises(redis_lib.exceptions.AuthenticationError):
            ui_main._wait_for_redis(r, retry_seconds=0)
        assert r.calls == 1
