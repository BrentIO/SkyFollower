"""Serves the map's METAR stations from the management UI's nearby-METAR
endpoint, flattened to the shape the frontend consumes."""

from __future__ import annotations

import json
import logging
import ssl
import threading
import time
import urllib.parse
import urllib.request
from typing import Callable, Optional

from shared.timing import (
    MAP_METAR_CACHE_TTL_SECONDS,
    MAP_METAR_FAILURE_RETRY_DELAY_SECONDS,
    MAP_METAR_FETCH_TIMEOUT_SECONDS,
    MAP_METAR_REPORT_MAX_AGE_SECONDS,
    MAP_METAR_STALE_SERVE_AGE_SECONDS,
)

logger = logging.getLogger("map.metar")

RADIUS_NM = 200

_AIRPORT_FIELDS = ("icao_code", "iata_code", "name", "phonic", "city", "region", "country")
_TYPE_PRIORITY = {"large_airport": 0, "medium_airport": 1, "small_airport": 2}
_OTHER_TYPE_PRIORITY = 3


def build_ssl_context(ca_bundle: Optional[str], insecure: bool) -> Optional[ssl.SSLContext]:
    if insecure:
        logger.warning("MAP_MANAGEMENT_UI_INSECURE_TLS is set; the management UI's certificate is not verified.")
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return context
    if ca_bundle:
        return ssl.create_default_context(cafile=ca_bundle)
    return None


def flatten_station(entry: dict) -> Optional[dict]:
    metar = entry.get("metar")
    if not isinstance(metar, dict) or not metar.get("station_id"):
        return None
    station = {k: entry[k] for k in _AIRPORT_FIELDS if entry.get(k) is not None}
    station.update(metar)
    if entry.get("type") is not None:
        station["station_priority"] = _TYPE_PRIORITY.get(entry["type"], _OTHER_TYPE_PRIORITY)
    return station


def _http_get_json(url: str, context: Optional[ssl.SSLContext]):
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(request, timeout=MAP_METAR_FETCH_TIMEOUT_SECONDS, context=context) as response:
        return json.loads(response.read())


class MetarProxy:
    def __init__(
        self,
        base_url: Optional[str],
        center_latitude: Optional[float],
        center_longitude: Optional[float],
        ca_bundle: Optional[str] = None,
        insecure_tls: bool = False,
        fetch: Optional[Callable[[str], object]] = None,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._enabled = bool(base_url) and center_latitude is not None and center_longitude is not None
        self._clock = clock
        self._lock = threading.Lock()
        self._cached: Optional[dict] = None
        self._cached_at = 0.0
        self._next_attempt_at = 0.0
        self._failing = False
        self._url = ""
        self._fetch = fetch
        if self._enabled:
            query = urllib.parse.urlencode({"lat": center_latitude, "lon": center_longitude, "radius_nm": RADIUS_NM})
            self._url = f"{base_url.rstrip('/')}/api/metar?{query}"
            if fetch is None:
                context = build_ssl_context(ca_bundle, insecure_tls)
                self._fetch = lambda url: _http_get_json(url, context)

    @property
    def enabled(self) -> bool:
        return self._enabled

    def _empty(self) -> dict:
        return {"max_age_seconds": MAP_METAR_REPORT_MAX_AGE_SECONDS, "stations": []}

    def get(self) -> dict:
        if not self._enabled:
            return self._empty()
        with self._lock:
            now = self._clock()
            if self._cached is not None and now - self._cached_at < MAP_METAR_CACHE_TTL_SECONDS:
                return self._cached
            if now < self._next_attempt_at:
                return self._fallback(now)
            try:
                payload = self._fetch(self._url)
                if not isinstance(payload, list):
                    raise ValueError("unexpected response shape")
            except Exception as exc:
                if not self._failing:
                    logger.warning("Management UI METAR request failed: %r", exc)
                self._failing = True
                self._next_attempt_at = now + MAP_METAR_FAILURE_RETRY_DELAY_SECONDS
                return self._fallback(now)
            if self._failing:
                logger.info("Management UI METAR request recovered.")
            self._failing = False
            stations = [s for s in (flatten_station(e) for e in payload if isinstance(e, dict)) if s]
            self._cached = {"max_age_seconds": MAP_METAR_REPORT_MAX_AGE_SECONDS, "stations": stations}
            self._cached_at = now
            return self._cached

    def _fallback(self, now: float) -> dict:
        if self._cached is not None and now - self._cached_at < MAP_METAR_STALE_SERVE_AGE_SECONDS:
            return self._cached
        return self._empty()
