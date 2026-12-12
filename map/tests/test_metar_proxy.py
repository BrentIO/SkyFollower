import ssl

import pytest

from map import main as map_main
from map import metar_proxy
from map.metar_proxy import MetarProxy, build_ssl_context, flatten_station


def _entry(icao="KATL", **extra):
    return {
        "icao_code": icao, "iata_code": "ATL", "name": "Hartsfield-Jackson", "phonic": "Atlanta Hartsfield Jackson", "city": "Atlanta",
        "region": "US-GA", "country": "US", "type": "large_airport", "distance_nm": 12.3,
        "metar": {"station_id": icao, "lat": 33.6, "lon": -84.4, "observed_at": 1000.0, "raw": "KATL 1Z"},
        **extra,
    }


class _Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _proxy(fetch, clock=None, **kw):
    kw.setdefault("base_url", "https://mui:18443/")
    return MetarProxy(center_latitude=33.9, center_longitude=-84.5, fetch=fetch, clock=clock or _Clock(), **kw)


def test_flatten_merges_airport_fields_and_report():
    station = flatten_station(_entry())
    assert station["station_id"] == "KATL"
    assert station["name"] == "Hartsfield-Jackson"
    assert station["city"] == "Atlanta" and station["iata_code"] == "ATL"
    assert station["phonic"] == "Atlanta Hartsfield Jackson"
    assert station["raw"] == "KATL 1Z" and station["lat"] == 33.6
    assert station["station_priority"] == 0


def test_flatten_without_airport_record_has_no_priority_or_name():
    station = flatten_station({"icao_code": "KXYZ", "metar": {"station_id": "KXYZ", "lat": 1, "lon": 2, "observed_at": 5, "raw": "r"}})
    assert "name" not in station and "station_priority" not in station


def test_flatten_skips_entry_without_metar():
    assert flatten_station({"icao_code": "KATL"}) is None


def test_proxy_success_calls_management_ui_with_center_and_radius():
    urls = []

    def fetch(url):
        urls.append(url)
        return [_entry()]

    result = _proxy(fetch).get()
    assert urls == ["https://mui:18443/api/metar?lat=33.9&lon=-84.5&radius_nm=250"]
    assert result["max_age_seconds"] > 0
    assert [s["station_id"] for s in result["stations"]] == ["KATL"]


def test_proxy_cache_reuses_response_then_refreshes():
    clock, calls = _Clock(), []

    def fetch(url):
        calls.append(url)
        return [_entry()]

    proxy = _proxy(fetch, clock)
    proxy.get()
    clock.now += 10
    proxy.get()
    assert len(calls) == 1
    clock.now += metar_proxy.MAP_METAR_CACHE_TTL_SECONDS
    proxy.get()
    assert len(calls) == 2


def test_proxy_upstream_failure_is_empty_with_one_warning(caplog):
    clock, calls = _Clock(), []

    def fetch(url):
        calls.append(url)
        raise OSError("down")

    proxy = _proxy(fetch, clock)
    with caplog.at_level("WARNING", logger="map.metar"):
        for _ in range(5):
            assert proxy.get()["stations"] == []
            clock.now += metar_proxy.MAP_METAR_FAILURE_RETRY_DELAY_SECONDS
    assert len(calls) == 5
    assert len([r for r in caplog.records if r.levelname == "WARNING"]) == 1


def test_proxy_failure_backoff_avoids_hammering():
    clock, calls = _Clock(), []

    def fetch(url):
        calls.append(url)
        raise OSError("down")

    proxy = _proxy(fetch, clock)
    proxy.get()
    proxy.get()
    assert len(calls) == 1


def test_proxy_serves_last_good_briefly_then_empty():
    clock, state = _Clock(), {"fail": False}

    def fetch(url):
        if state["fail"]:
            raise OSError("down")
        return [_entry()]

    proxy = _proxy(fetch, clock)
    assert proxy.get()["stations"]
    state["fail"] = True
    clock.now += metar_proxy.MAP_METAR_CACHE_TTL_SECONDS + 1
    assert proxy.get()["stations"]
    clock.now += metar_proxy.MAP_METAR_STALE_SERVE_AGE_SECONDS
    assert proxy.get()["stations"] == []


def test_proxy_recovery_logs_once_and_warns_again_next_outage(caplog):
    clock, state = _Clock(), {"fail": True}

    def fetch(url):
        if state["fail"]:
            raise OSError("down")
        return []

    proxy = _proxy(fetch, clock)
    with caplog.at_level("WARNING", logger="map.metar"):
        proxy.get()
        state["fail"] = False
        clock.now += 100
        proxy.get()
        state["fail"] = True
        clock.now += 1000
        proxy.get()
    assert len([r for r in caplog.records if r.levelname == "WARNING"]) == 2


def test_proxy_malformed_response_is_a_failure():
    assert _proxy(lambda url: {"detail": "x"}).get()["stations"] == []


@pytest.mark.parametrize("kwargs", [
    {"base_url": None},
    {"base_url": ""},
])
def test_proxy_unconfigured_never_fetches(kwargs):
    def fetch(url):
        raise AssertionError("must not be called")

    proxy = _proxy(fetch, **kwargs)
    assert not proxy.enabled
    assert proxy.get()["stations"] == []


def test_proxy_without_center_never_fetches():
    proxy = MetarProxy("https://mui", None, None, fetch=lambda url: pytest.fail("called"))
    assert proxy.get()["stations"] == []


def test_ssl_default_uses_system_trust():
    assert build_ssl_context(None, False) is None


def test_ssl_ca_bundle_is_loaded(tmp_path, monkeypatch):
    seen = {}
    monkeypatch.setattr(ssl, "create_default_context", lambda cafile=None: seen.setdefault("cafile", cafile) or object())
    build_ssl_context("/app/trust/ca.pem", False)
    assert seen["cafile"] == "/app/trust/ca.pem"


def test_ssl_insecure_disables_verification_and_warns(caplog):
    with caplog.at_level("WARNING", logger="map.metar"):
        context = build_ssl_context(None, True)
    assert context.verify_mode == ssl.CERT_NONE and context.check_hostname is False
    assert any("not verified" in r.message for r in caplog.records)


def test_get_metar_endpoint_returns_proxy_result(monkeypatch):
    monkeypatch.setattr(map_main, "_metar", _proxy(lambda url: [_entry()]))
    assert map_main.get_metar()["stations"][0]["station_id"] == "KATL"
