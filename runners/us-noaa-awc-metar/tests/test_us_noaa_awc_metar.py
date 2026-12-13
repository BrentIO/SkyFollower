"""Tests for the US NOAA Aviation Weather METAR data runner."""

from __future__ import annotations

import gzip
import importlib.util
import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

_RUNNER_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_REPO_ROOT = os.path.abspath(os.path.join(_RUNNER_DIR, "..", ".."))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

_spec = importlib.util.spec_from_file_location("us_noaa_awc_metar_main", os.path.join(_RUNNER_DIR, "main.py"))
_mod = importlib.util.module_from_spec(_spec)
sys.modules["us_noaa_awc_metar_main"] = _mod
_spec.loader.exec_module(_mod)

from shared.timing import METAR_POLL_INTERVAL_SECONDS, METAR_TTL_SECONDS

HEADER = (
    "raw_text,station_id,observation_time,latitude,longitude,temp_c,dewpoint_c,"
    "wind_dir_degrees,wind_speed_kt,wind_gust_kt,visibility_statute_mi,altim_in_hg,"
    "wx_string,sky_cover,cloud_base_ft_agl,sky_cover,cloud_base_ft_agl,"
    "sky_cover,cloud_base_ft_agl,sky_cover,cloud_base_ft_agl,flight_category"
)


def _csv(*rows: str, header: str = HEADER) -> bytes:
    return ("\n".join([header, *rows]) + "\n").encode()


KATL = (
    '"KATL 121852Z 27010G18KT 10SM FEW040 BKN250 18/09 A3012 RMK AO2",KATL,'
    "2026-12-12T18:52:00Z,33.63,-84.44,18,9,270,10,18,10+,30.12,,FEW,4000,BKN,25000,,,,,VFR"
)
KJFK_VRB = (
    '"KJFK 121851Z VRB03KT 3SM -RA BR OVC008 12/11 A2992",KJFK,'
    "2026-12-12T18:51:00Z,40.64,-73.78,12,11,0,3,,3,29.92,-RA BR,OVC,800,,,,,,,IFR"
)
EGLL_CAVOK = (
    '"EGLL 121850Z 24005KT CAVOK 10/05 Q1020",EGLL,'
    "2026-12-12T18:50:00Z,51.48,-0.45,10,5,240,5,,10+,30.12,,,,,,,,,,VFR"
)
KSEA_CLR = (
    '"KSEA 121853Z 00000KT 10SM CLR 08/03 A3010 RMK AO2",KSEA,'
    "2026-12-12T18:53:00Z,47.45,-122.31,8,3,0,0,,10+,30.10,,,,,,,,,,VFR"
)


class TestParse:
    def test_basic_fields_and_clouds(self):
        report = {r["station_id"]: r for r in _mod.parse_reports(_csv(KATL))}["KATL"]
        assert report["lat"] == 33.63 and report["lon"] == -84.44
        assert report["wind_dir_deg"] == 270
        assert report["wind_speed_kt"] == 10 and report["wind_gust_kt"] == 18
        assert report["clouds"] == [{"cover": "FEW", "base_ft": 4000}, {"cover": "BKN", "base_ft": 25000}]
        assert report["flight_category"] == "VFR"
        assert report["altimeter_inhg"] == 30.12
        assert report["raw"].startswith("KATL")
        assert report["observed_at"] == 1797101520

    def test_variable_wind_drops_direction(self):
        report = _mod.parse_reports(_csv(KJFK_VRB))[0]
        assert report["wind_variable"] is True
        assert "wind_dir_deg" not in report
        assert report["weather"] == "-RA BR"

    @pytest.mark.parametrize("row,token", [(EGLL_CAVOK, "CAVOK"), (KSEA_CLR, "CLR")])
    def test_clear_sky_tokens(self, row, token):
        report = _mod.parse_reports(_csv(row))[0]
        assert report["sky_clear"] == token
        assert "clouds" not in report

    def test_skc_token(self):
        row = KSEA_CLR.replace("CLR", "SKC")
        assert _mod.parse_reports(_csv(row))[0]["sky_clear"] == "SKC"

    def test_no_radius_filter(self):
        stations = {r["station_id"] for r in _mod.parse_reports(_csv(KATL, EGLL_CAVOK, KSEA_CLR))}
        assert stations == {"KATL", "EGLL", "KSEA"}

    def test_latest_report_per_station_wins(self):
        older = KATL.replace("18:52:00Z", "17:52:00Z").replace("27010G18KT", "09005KT")
        reports = _mod.parse_reports(_csv(KATL, older))
        assert len(reports) == 1 and "27010G18KT" in reports[0]["raw"]

    def test_rows_without_coordinates_or_time_dropped(self):
        no_lat = KATL.replace("33.63,-84.44", ",")
        no_time = KSEA_CLR.replace("2026-12-12T18:53:00Z", "")
        out_of_range = EGLL_CAVOK.replace("51.48", "91")
        assert [r["station_id"] for r in _mod.parse_reports(_csv(no_lat, no_time, out_of_range, KJFK_VRB))] == ["KJFK"]

    def test_unknown_flight_category_absent(self):
        row = KATL.replace(",VFR", ",")
        assert "flight_category" not in _mod.parse_reports(_csv(row))[0]

    def test_missing_expected_columns_raises(self):
        with pytest.raises(ValueError, match="missing expected columns"):
            _mod.parse_reports(_csv("a,b", header="station_id,raw_text"))

    def test_no_rows_raises(self):
        with pytest.raises(ValueError, match="no reports"):
            _mod.parse_reports(_csv())


class FakeRedis:
    """Just enough of redis-py for write_to_redis: records keys, TTLs, geo."""

    def __init__(self):
        self.docs: dict = {}
        self.ttls: dict = {}
        self.geo: dict = {}

    def delete(self, key):
        self.geo.pop(key, None)

    def pipeline(self):
        return _Pipe(self)

    def json(self, encoder=None):
        return self._json

    @property
    def _json(self):
        return self


class _Pipe:
    def __init__(self, store):
        self.store = store
        self.ops = []

    def json(self, encoder=None):
        return self

    def set(self, key, path, obj, nx=False):
        self.ops.append(lambda: self.store.docs.__setitem__(key, obj))

    def expire(self, key, ttl):
        self.ops.append(lambda: self.store.ttls.__setitem__(key, ttl))

    def geoadd(self, key, values):
        def run():
            geo = self.store.geo.setdefault(key, {})
            for i in range(0, len(values), 3):
                geo[values[i + 2]] = (values[i], values[i + 1])
        self.ops.append(run)

    def rename(self, src, dst):
        self.ops.append(lambda: self.store.geo.__setitem__(dst, self.store.geo.pop(src)))

    def execute(self):
        for op in self.ops:
            op()
        self.ops = []


class TestWrite:
    def test_keys_ttl_and_geo(self):
        r = FakeRedis()
        reports = _mod.parse_reports(_csv(KATL, EGLL_CAVOK))
        assert _mod.write_to_redis(reports, r, METAR_TTL_SECONDS) == 2
        assert set(r.docs) == {"metar:KATL", "metar:EGLL"}
        assert set(r.ttls.values()) == {METAR_TTL_SECONDS}
        assert r.ttls["metar:stations"] == METAR_TTL_SECONDS
        assert r.geo["metar:stations"] == {"KATL": (-84.44, 33.63), "EGLL": (-0.45, 51.48)}
        assert "metar:stations:building" not in r.geo

    def test_station_that_stops_reporting_leaves_geo(self):
        r = FakeRedis()
        _mod.write_to_redis(_mod.parse_reports(_csv(KATL, EGLL_CAVOK)), r, METAR_TTL_SECONDS)
        _mod.write_to_redis(_mod.parse_reports(_csv(KATL)), r, METAR_TTL_SECONDS)
        assert set(r.geo["metar:stations"]) == {"KATL"}

    def test_batches(self):
        r = FakeRedis()
        reports = [{"station_id": f"K{i:03d}", "lat": 1.0, "lon": 2.0, "observed_at": 1} for i in range(2500)]
        assert _mod.write_to_redis(reports, r, METAR_TTL_SECONDS) == 2500
        assert len(r.geo["metar:stations"]) == 2500


class _AirportPipe:
    def __init__(self, store):
        self.store = store
        self.ops = []

    def exists(self, key):
        self.ops.append(1 if key in self.store else 0)

    def get(self, key):
        self.ops.append(self.store.get(key))

    def execute(self):
        return self.ops


class _AirportRedis:
    """store maps full Redis keys to values; a plain set of airport codes is accepted for brevity."""

    def __init__(self, airports=(), aliases=None):
        self.store = {f"airport:{c}": {} for c in airports}
        self.store.update({f"airport_alias:{a}": t for a, t in (aliases or {}).items()})

    def pipeline(self):
        return _AirportPipe(self.store)


def _station(station_id, observed=1):
    return {"station_id": station_id, "lat": 1.0, "lon": 2.0, "observed_at": observed}


class TestNormalizeStationIds:
    def _ids(self, stations, airports=(), aliases=None):
        out = _mod.normalize_station_ids([_station(s) for s in stations], _AirportRedis(airports, aliases))
        return [r["station_id"] for r in out]

    def test_k_strip_normalizes_raw_untouched(self):
        report = {**_station("K2J9"), "raw": "K2J9 121853Z"}
        out = _mod.normalize_station_ids([report], _AirportRedis({"2J9"}))
        assert out[0]["station_id"] == "2J9"
        assert out[0]["raw"] == "K2J9 121853Z"

    @pytest.mark.parametrize("station,ident", [("PFZK", "Z13"), ("PFSV", "SVS"), ("PAGX", "KGX")])
    def test_alias_normalizes(self, station, ident):
        assert self._ids([station], {ident}, {station: ident}) == [ident]

    def test_k_ident_station_stored_under_local_code_raw_untouched(self):
        report = {**_station("K4A6"), "raw": "METAR K4A6 121853Z"}
        out = _mod.normalize_station_ids([report], _AirportRedis({"4A6"}, {"K4A6": "4A6"}))
        assert (out[0]["station_id"], out[0]["raw"]) == ("4A6", "METAR K4A6 121853Z")

    def test_local_code_station_stored_under_four_letter_airport(self):
        assert self._ids(["ATL"], {"KATL"}, {"ATL": "KATL"}) == ["KATL"]

    def test_alias_beats_k_strip(self):
        assert self._ids(["KABC"], {"ABC", "XYZ"}, {"KABC": "XYZ"}) == ["XYZ"]

    def test_exact_beats_alias_and_k_strip(self):
        assert self._ids(["KATL"], {"KATL", "ATL", "OTH"}, {"KATL": "OTH"}) == ["KATL"]

    def test_alias_to_missing_airport_ignored(self):
        assert self._ids(["PFZK"], set(), {"PFZK": "Z13"}) == ["PFZK"]

    def test_alias_to_missing_airport_falls_through_to_k_strip(self):
        assert self._ids(["KABC"], {"ABC"}, {"KABC": "GONE"}) == ["ABC"]

    def test_k_station_without_any_airport_kept(self):
        assert self._ids(["K2J9"]) == ["K2J9"]

    def test_non_k_stations_untouched_and_never_prefixed(self):
        assert self._ids(["EGLL", "ABC"], {"ABC", "EGLL"}) == ["ABC", "EGLL"]

    def test_collision_keeps_latest(self):
        out = _mod.normalize_station_ids([_station("2J9", 1), _station("K2J9", 5)], _AirportRedis({"2J9"}))
        assert [(r["station_id"], r["observed_at"]) for r in out] == [("2J9", 5)]


class TestMain:
    def _run(self, download_side_effect=None, data=b""):
        r = MagicMock()
        cfg = {"redis": {}, "mqtt": {}}
        with patch.object(_mod, "load_config", return_value=cfg), \
             patch.object(_mod, "build_redis_client", return_value=r), \
             patch.object(_mod, "download", side_effect=download_side_effect, return_value=data), \
             patch.object(_mod, "publish_completion_stats") as publish:
            try:
                _mod.main()
                code = 0
            except SystemExit as exc:
                code = exc.code
        return r, publish, code

    def test_failed_download_writes_nothing_and_reports_failure(self):
        r, publish, code = self._run(download_side_effect=RuntimeError("HTTP 503"))
        assert code == 1
        r.pipeline.assert_not_called()
        r.delete.assert_not_called()
        assert publish.call_args.args[1:] == (0, "failure")

    def test_unreadable_file_writes_nothing(self):
        r, publish, code = self._run(data=_csv("a,b", header="station_id,raw_text"))
        assert code == 1
        r.pipeline.assert_not_called()
        assert publish.call_args.args[2] == "failure"

    def test_success(self):
        r, publish, code = self._run(data=_csv(KATL))
        assert code == 0
        assert publish.call_args.args[1:] == (1, "success")


def test_download_decompresses():
    response = MagicMock(status_code=200, content=gzip.compress(b"abc"))
    with patch.object(_mod.requests, "get", return_value=response):
        assert _mod.download("http://x") == b"abc"


def test_download_http_error():
    with patch.object(_mod.requests, "get", return_value=MagicMock(status_code=500, content=b"")):
        with pytest.raises(RuntimeError):
            _mod.download("http://x")


def test_ttl_outlasts_two_polls():
    assert METAR_TTL_SECONDS > 2 * METAR_POLL_INTERVAL_SECONDS


class TestHomeAssistantNames:
    def test_device_and_entity_names_use_the_display_name(self):
        client = MagicMock()
        with patch.object(_mod, "publish_register") as register:
            _mod._publish_ha_autodiscovery(client)
        device = register.call_args.args[1]
        assert device["name"] == "SkyFollower US \U0001F1FA\U0001F1F8 NOAA Aviation Weather METAR Runner"
        assert device["model"] == "US \U0001F1FA\U0001F1F8 NOAA Aviation Weather METAR Runner"
        names = [json.loads(c.args[1])["name"] for c in client.publish.call_args_list]
        assert names == [
            "US NOAA Aviation Weather METAR Records Imported",
            "US NOAA Aviation Weather METAR Last Run At",
            "US NOAA Aviation Weather METAR Last Run Status",
        ]
