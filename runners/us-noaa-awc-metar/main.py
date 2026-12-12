#!/usr/bin/env python3
"""
SkyFollower NOAA Aviation Weather Center METAR Data Runner

Downloads the Aviation Weather Center's current METAR cache file, writes one
metar:{icao} JSON record per station with a 90-minute TTL, rebuilds the
metar:stations geo index of the stations reporting, publishes MQTT completion
stats, then exits.

Data source: https://aviationweather.gov/data/cache/metars.cache.csv.gz
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from typing import Optional

import paho.mqtt.client as mqtt
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from shared.config import ConfigError, load_config
from shared.timing import METAR_FETCH_TIMEOUT_SECONDS, METAR_TTL_SECONDS
from shared.redis_client import build_redis_client
from shared.ha_discovery import build_ha_device
from shared.redis_keys import METAR_GEO_KEY, airport_key, metar_key
from shared.redis_json import set_json
from shared.mqtt import build_mqtt_client
from shared.mqtt_register import publish_register
from shared.logging_setup import configure_logging

logger = logging.getLogger("us-noaa-awc-metar")

DOWNLOAD_URL = "https://aviationweather.gov/data/cache/metars.cache.csv.gz"
MQTT_ROOT = "SkyFollower/runner/us-noaa-awc-metar"

_USER_AGENT = "P5Software SkyFollower"
# Far above the real size; guards against a runaway response.
_MAX_DOWNLOAD_BYTES = 20 * 1024 * 1024
_BATCH_SIZE = 1000

_FLIGHT_CATEGORIES = frozenset(("VFR", "MVFR", "IFR", "LIFR"))
# Raw-report tokens meaning no cloud to list; the file leaves sky_cover blank.
_CLEAR_SKY_TOKENS = ("CAVOK", "CLR", "SKC")


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------

def download(url: str) -> bytes:
    """GET `url` and return the decompressed body."""
    logger.info("Downloading METAR cache from %s", url)
    response = requests.get(
        url, headers={"User-Agent": _USER_AGENT}, timeout=METAR_FETCH_TIMEOUT_SECONDS
    )
    if response.status_code != 200:
        raise RuntimeError(f"Download failed with HTTP {response.status_code}")
    if len(response.content) > _MAX_DOWNLOAD_BYTES:
        raise ValueError(f"{url} is larger than {_MAX_DOWNLOAD_BYTES} bytes")
    logger.info("Download complete (%d bytes).", len(response.content))
    return gzip.decompress(response.content)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def _number(value: str) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number.is_integer() else number


def _epoch(value: str) -> Optional[float]:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def parse_reports(data: bytes) -> list[dict]:
    """The latest report per station. Raises ValueError when `data` isn't a
    usable reports file."""
    rows = csv.reader(io.StringIO(data.decode("utf-8", errors="replace")))
    header = next(rows, [])
    # sky_cover and cloud_base_ft_agl repeat, so columns are found by position.
    columns = {name: index for index, name in reversed(list(enumerate(header)))}
    required = ("raw_text", "station_id", "observation_time", "latitude", "longitude", "flight_category")
    if any(name not in columns for name in required):
        raise ValueError("METAR file is missing expected columns")
    cloud_columns = [
        (index, index + 1)
        for index, name in enumerate(header)
        if name == "sky_cover" and header[index + 1 : index + 2] == ["cloud_base_ft_agl"]
    ]

    reports: dict[str, dict] = {}
    total = 0
    for row in rows:
        if len(row) != len(header):
            continue
        total += 1

        def field(name: str) -> str:
            return row[columns[name]].strip() if name in columns else ""

        station_id = field("station_id").upper()
        lat, lon = _number(field("latitude")), _number(field("longitude"))
        observed = _epoch(field("observation_time"))
        if not station_id or lat is None or lon is None or observed is None:
            continue
        # Outside the range Redis GEOADD accepts.
        if not (-85.05112878 <= lat <= 85.05112878 and -180 <= lon <= 180):
            continue
        previous = reports.get(station_id)
        if previous and previous["observed_at"] >= observed:
            continue

        raw = field("raw_text")
        tokens = raw.split(" RMK ")[0].split()
        category = field("flight_category")
        clouds = []
        for cover_index, base_index in cloud_columns:
            cover = row[cover_index].strip()
            if cover:
                clouds.append({"cover": cover, "base_ft": _number(row[base_index])})
        variable = any(t.startswith("VRB") and t.endswith(("KT", "MPS")) for t in tokens)
        report = {
            "station_id": station_id,
            "lat": lat,
            "lon": lon,
            "observed_at": observed,
            "flight_category": category if category in _FLIGHT_CATEGORIES else None,
            "raw": raw,
            "wind_variable": variable or None,
            # The file reports a variable wind as direction 0.
            "wind_dir_deg": None if variable else _number(field("wind_dir_degrees")),
            "wind_speed_kt": _number(field("wind_speed_kt")),
            "wind_gust_kt": _number(field("wind_gust_kt")),
            "visibility_sm": field("visibility_statute_mi") or None,
            "weather": field("wx_string") or None,
            "clouds": clouds or None,
            "sky_clear": next((t for t in tokens if t in _CLEAR_SKY_TOKENS), None),
            "temperature_c": _number(field("temp_c")),
            "dewpoint_c": _number(field("dewpoint_c")),
            "altimeter_inhg": _number(field("altim_in_hg")),
        }
        reports[station_id] = {k: v for k, v in report.items() if v is not None}

    if not total:
        raise ValueError("METAR file has no reports")
    return sorted(reports.values(), key=lambda r: r["station_id"])


# ---------------------------------------------------------------------------
# Station id normalization
# ---------------------------------------------------------------------------

def normalize_station_ids(reports: list[dict], r) -> list[dict]:
    """Re-key a K-prefixed station to its airport's own code, only when no
    airport has the K-prefixed id and one has the unprefixed id."""
    candidates = [rep["station_id"] for rep in reports if len(rep["station_id"]) == 4 and rep["station_id"][0] == "K"]
    renames: dict[str, str] = {}
    for start in range(0, len(candidates), _BATCH_SIZE):
        batch = candidates[start : start + _BATCH_SIZE]
        pipe = r.pipeline()
        for station in batch:
            pipe.json().get(airport_key(station))
            pipe.json().get(airport_key(station[1:]))
        results = pipe.execute()
        for i, station in enumerate(batch):
            exact, stripped = results[2 * i], results[2 * i + 1]
            if exact is None and stripped is not None:
                renames[station] = station[1:]

    merged: dict[str, dict] = {}
    for rep in reports:
        station = renames.get(rep["station_id"])
        if station:
            rep = {**rep, "station_id": station}
        existing = merged.get(rep["station_id"])
        if not existing or existing["observed_at"] < rep["observed_at"]:
            merged[rep["station_id"]] = rep
    if renames:
        logger.info("Normalized %d K-prefixed stations to their airport's local code.", len(renames))
    return sorted(merged.values(), key=lambda rep: rep["station_id"])


# ---------------------------------------------------------------------------
# Write to Redis
# ---------------------------------------------------------------------------

def write_to_redis(reports: list[dict], r, ttl: int) -> int:
    """Write every report, then swap in a freshly built geo index so it holds
    exactly these stations. Returns the number of reports written."""
    tmp_geo = f"{METAR_GEO_KEY}:building"
    r.delete(tmp_geo)

    count = 0
    for start in range(0, len(reports), _BATCH_SIZE):
        batch = reports[start : start + _BATCH_SIZE]
        pipe = r.pipeline()
        for report in batch:
            key = metar_key(report["station_id"])
            set_json(pipe, key, report)
            pipe.expire(key, ttl)
        pipe.geoadd(tmp_geo, [v for rep in batch for v in (rep["lon"], rep["lat"], rep["station_id"])])
        pipe.execute()
        count += len(batch)

    pipe = r.pipeline()
    pipe.rename(tmp_geo, METAR_GEO_KEY)
    pipe.expire(METAR_GEO_KEY, ttl)
    pipe.execute()
    logger.info("Wrote %d METAR records to Redis.", count)
    return count


# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------

def publish_completion_stats(
    cfg: dict,
    records_imported: int,
    status: str,
) -> None:
    """Publish completion statistics to MQTT, one retained topic per stat."""
    mc = cfg.get("mqtt")
    if not mc or not mc.get("host"):
        logger.info("No MQTT config; skipping stats publish.")
        return

    run_at = datetime.now(timezone.utc).isoformat()

    client = build_mqtt_client(mc)
    connected = False

    refused = None

    def _on_connect(c, userdata, flags, reason_code, properties):
        nonlocal connected, refused
        if getattr(reason_code, "is_failure", False):
            refused = reason_code
        else:
            connected = True

    client.on_connect = _on_connect

    try:
        client.connect(mc["host"], port=mc.get("port", 1883), keepalive=60)
        client.loop_start()

        deadline = time.monotonic() + 5
        while not connected and refused is None and time.monotonic() < deadline:
            time.sleep(0.05)

        if not connected:
            if refused is not None:
                logger.warning("MQTT connection refused (%s); skipping stats publish.", refused)
            else:
                logger.warning("MQTT connect timed out; skipping stats publish.")
            client.loop_stop()
            return

        base = MQTT_ROOT + "/statistic"
        client.publish(f"{base}/records_imported", str(records_imported), retain=True)
        client.publish(f"{base}/last_run_at", run_at, retain=True)
        client.publish(f"{base}/last_run_status", status.capitalize(), retain=True)

        _publish_ha_autodiscovery(client)

        time.sleep(0.5)
        client.loop_stop()
        client.disconnect()
        logger.info("MQTT stats published (status=%s, records=%d).", status, records_imported)

    except Exception as exc:
        logger.warning("MQTT publish failed: %s", exc)
        try:
            client.loop_stop()
        except Exception:
            pass


def _publish_ha_autodiscovery(client: mqtt.Client) -> None:
    device = build_ha_device(
        identifier="SkyFollower_runner_us_noaa_awc_metar",
        name="SkyFollower NOAA AWC METAR Runner",
        model="NOAA AWC METAR Runner",
        configuration_url="https://brentio.github.io/SkyFollower/runners/us-noaa-awc-metar.html",
    )
    publish_register(client, device)
    stats = [
        ("records_imported", "NOAA AWC METAR Records Imported", "mdi:weather-partly-cloudy", "measurement"),
        ("last_run_at", "NOAA AWC METAR Last Run At", "mdi:clock", None),
        ("last_run_status", "NOAA AWC METAR Last Run Status", "mdi:check-circle", None),
    ]
    for name, friendly_name, icon, state_class in stats:
        payload: dict = {
            "state_topic": f"{MQTT_ROOT}/statistic/{name}",
            "name": friendly_name,
            "unique_id": f"SkyFollower_runner_us_noaa_awc_metar_{name}",
            "object_id": f"SkyFollower_runner_us_noaa_awc_metar_{name}",
            "device": device,
            "icon": icon,
        }
        if state_class:
            payload["state_class"] = state_class
        if name == "last_run_at":
            payload["device_class"] = "timestamp"
        client.publish(
            f"homeassistant/sensor/SkyFollower_runner_us_noaa_awc_metar_{name}/config",
            json.dumps(payload),
            retain=True,
        )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    try:
        cfg = load_config("redis", "mqtt")
    except ConfigError as exc:
        configure_logging()
        logger.critical("%s", exc)
        sys.exit(1)

    configure_logging(cfg.get("log_level"))

    r = build_redis_client(cfg["redis"])

    status = "failure"
    records_imported = 0

    try:
        reports = normalize_station_ids(parse_reports(download(DOWNLOAD_URL)), r)
        records_imported = write_to_redis(reports, r, METAR_TTL_SECONDS)
        status = "success"
        logger.info("METAR runner completed successfully. Records imported: %d", records_imported)
    except Exception as exc:
        logger.error("METAR runner failed: %s", exc, exc_info=True)
        status = "failure"
    finally:
        try:
            publish_completion_stats(cfg, records_imported, status)
        except Exception as exc:
            logger.warning("Failed to publish MQTT stats: %s", exc)

    if status != "success":
        sys.exit(1)


if __name__ == "__main__":
    main()
