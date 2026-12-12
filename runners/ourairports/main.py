#!/usr/bin/env python3
"""
SkyFollower OurAirports Data Runner

Downloads the OurAirports airports CSV, keeps 3- and 4-character idents,
computes a voice-friendly phonic name for each airport, stages records in
local SQLite, writes airport enrichment data to Redis with a 14-day TTL,
publishes MQTT completion stats, then exits.

Data source: https://davidmegginson.github.io/ourairports-data/airports.csv
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import redis as redis_lib
import requests

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from redis.commands.search.field import TagField
from redis.commands.search.index_definition import IndexDefinition, IndexType

from shared.config import ConfigError, load_config
from shared.timing import ENRICHMENT_TTL_SECONDS
from shared.redis_client import build_redis_client
from shared.ha_discovery import build_ha_device
from shared.redis_keys import AIRPORT_SEARCH_INDEX, airport_alias_key, airport_key
from shared.redis_json import set_json
from shared.mqtt import build_mqtt_client
from shared.mqtt_register import publish_register
from shared.logging_setup import configure_logging
from shared.sqlite_staging import open_staging_db

logger = logging.getLogger("ourairports")

DOWNLOAD_URL = "https://davidmegginson.github.io/ourairports-data/airports.csv"
REGIONS_DOWNLOAD_URL = "https://davidmegginson.github.io/ourairports-data/regions.csv"
COUNTRIES_DOWNLOAD_URL = "https://davidmegginson.github.io/ourairports-data/countries.csv"
MQTT_ROOT = "SkyFollower/runner/ourairports"

# ---------------------------------------------------------------------------
# SQLite schema for local staging
# ---------------------------------------------------------------------------
_SCHEMA = """
CREATE TABLE airports (
    icao_code    TEXT PRIMARY KEY,
    iata_code    TEXT,
    name         TEXT,
    city         TEXT,
    region       TEXT,
    region_code  TEXT,
    country      TEXT,
    country_code TEXT,
    latitude     REAL,
    longitude    REAL,
    phonic       TEXT
);

CREATE TABLE airport_aliases (
    alias TEXT PRIMARY KEY,
    ident TEXT NOT NULL
);
"""

# ---------------------------------------------------------------------------
# Phonic name computation
# ---------------------------------------------------------------------------

# Optional host-provided JSON file mapping ICAO codes to exact phonic
# strings, returned verbatim by compute_phonic() with no further processing:
#   {"KXXX": "Spoken name exactly as desired", ...}
# Mounted as a directory rather than a single file, so a host file deleted
# later degrades to FileNotFoundError instead of failing container startup.
# Defaults to /app/config/phonic_overrides.json (override via
# OVERRIDES_PATH); loaded once at startup, missing file -> empty overrides.
_OVERRIDES_PATH = os.environ.get("OVERRIDES_PATH", "/app/config/phonic_overrides.json")


def _load_phonics_overrides() -> dict:
    try:
        with open(_OVERRIDES_PATH) as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


_PHONIC_OVERRIDES: dict = _load_phonics_overrides()


def _remove_international_airport(text: str) -> str:
    """Strip 'International' and 'Airport' and collapse extra spaces."""
    text = text.replace("International", "").replace("Airport", "")
    while "  " in text:
        text = text.replace("  ", " ")
    return text.strip()


def compute_phonic(icao_code: str, name: str, city: str) -> str:
    """Return a voice-friendly spoken name for an airport. Honors a
    phonics_overrides.json entry verbatim; otherwise applies the heuristics
    below, then strips "International"/"Airport" as a final step."""
    if not name:
        return ""

    # JSON override — returned exactly as written, no further processing.
    if icao_code in _PHONIC_OVERRIDES:
        return _PHONIC_OVERRIDES[icao_code]

    city = (city or "").strip()

    # "Greater …" airports and names containing " of " use the name as-is.
    if name.lower().startswith("greater") or " of " in name:
        phonic = name
    else:
        phonic = name
        if city and city.replace("/", " ").replace("-", " ") not in name:
            phonic = f"{city} {name}"

        # If phonic ends with city, move city to the front.
        if city and phonic.endswith(city):
            inner = name.replace(city, "").strip()
            phonic = f"{city} {inner}"

        # Strip trailing "/" or "-" artifacts (city-after-slash cases).
        if phonic.endswith("/") or phonic.endswith("-"):
            phonic = name

        # Normalise separators.
        phonic = phonic.replace("/", " ").replace("-", " ")
        while "  " in phonic:
            phonic = phonic.replace("  ", " ")

    # Always strip "International" and "Airport" as the final step.
    return _remove_international_airport(phonic)


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------

def download_csv(url: str) -> str:
    """Download the OurAirports CSV and return the text content."""
    logger.info("Downloading OurAirports CSV from %s", url)
    response = requests.get(url, timeout=120)
    if response.status_code != 200:
        raise RuntimeError(f"Download failed with HTTP {response.status_code}")
    logger.info("Download complete (%d bytes).", len(response.content))
    return response.text


# ---------------------------------------------------------------------------
# Parsing / filtering
# ---------------------------------------------------------------------------

def is_valid_icao(ident: str) -> bool:
    """Return True for a 3- or 4-character code."""
    return len(ident.strip()) in (3, 4)


_FOUR_LETTERS = re.compile(r"^[A-Z]{4}$")


def _code(row: dict, column: str) -> str:
    return row.get(column, "").strip().upper()


def _canonical_identifiers(rows: dict) -> tuple[dict, int]:
    """Map each ident to the key its airport is stored under, or omit it when
    no valid key exists. Candidates in order: a four-letter ident, icao_code,
    gps_code (four letters), local_code, then a 3- or 4-character ident; the
    first not already another airport's key wins. Four-letter idents claim
    first, the rest in sorted-ident order. Returns (mapping, number of
    candidates skipped because the key was taken)."""
    reserved = {i for i in rows if is_valid_icao(i)}
    canonical: dict[str, str] = {}
    keys: set[str] = set()
    for ident in sorted(i for i in rows if _FOUR_LETTERS.match(i)):
        canonical[ident] = ident
        keys.add(ident)

    contested = 0
    for ident in sorted(rows):
        if ident in canonical:
            continue
        row = rows[ident]
        candidates = [
            c for c in (
                _code(row, "icao_code") if _FOUR_LETTERS.match(_code(row, "icao_code")) else "",
                _code(row, "gps_code") if _FOUR_LETTERS.match(_code(row, "gps_code")) else "",
                _code(row, "local_code") if _code(row, "local_code") != ident else "",
            ) if c and c not in reserved
        ]
        if is_valid_icao(ident):
            candidates.append(ident)
        for candidate in candidates:
            if candidate in keys:
                contested += 1
                continue
            canonical[ident] = candidate
            keys.add(candidate)
            break
    return canonical, contested


def build_code_name_map(csv_text: str) -> dict:
    """Build a {code: name} map from OurAirports' regions.csv or
    countries.csv -- both share a `code`/`name` column pair, so one
    function covers both."""
    result: dict = {}
    reader = csv.DictReader(io.StringIO(csv_text))
    for row in reader:
        code = row.get("code", "").strip()
        name = row.get("name", "").strip()
        if code and name:
            result[code] = name
    return result


# ---------------------------------------------------------------------------
# SQLite staging
# ---------------------------------------------------------------------------

def stage_data(
    csv_text: str, db_path: str, regions_map: dict | None = None, countries_map: dict | None = None,
) -> sqlite3.Connection:
    """Parse the CSV and stage qualifying rows into a SQLite database."""
    regions_map = regions_map or {}
    countries_map = countries_map or {}
    logger.info("Opening staging database at %s", db_path)
    conn = open_staging_db(db_path, _SCHEMA)

    rows = {}
    for row in csv.DictReader(io.StringIO(csv_text)):
        rows[row.get("ident", "").strip().upper()] = row

    canonical, contested = _canonical_identifiers(rows)
    skipped = len(rows) - len(canonical)
    taken = set(canonical.values())

    claims: dict[str, str] = {}
    duplicate_claims = 0

    def claim(code: str, target: str) -> None:
        nonlocal duplicate_claims
        if not is_valid_icao(code) or code == target or code in taken:
            return
        if code in claims:
            duplicate_claims += claims[code] != target
        else:
            claims[code] = target

    for ident in sorted(canonical):
        if is_valid_icao(ident):
            claim(ident, canonical[ident])
    for ident in sorted(canonical):
        for column in ("icao_code", "gps_code", "local_code"):
            claim(_code(rows[ident], column), canonical[ident])

    cur = conn.cursor()
    for ident, key in sorted(canonical.items()):
        row = rows[ident]
        iata_code = row.get("iata_code", "").strip() or None
        name = row.get("name", "").strip() or None
        city = row.get("municipality", "").strip() or None
        region_code = row.get("iso_region", "").strip() or None
        country_code = row.get("iso_country", "").strip() or None
        # Fall back to the raw code on no match -- some iso_region values
        # are unassigned placeholders (e.g. "US-U-A") with no regions.csv
        # entry; the raw code is still more useful than blank.
        region = regions_map.get(region_code, region_code) if region_code else None
        country = countries_map.get(country_code, country_code) if country_code else None
        phonic = compute_phonic(key, name or "", city or "") or None

        try:
            latitude = float(row.get("latitude_deg", "")) or None
        except (ValueError, TypeError):
            latitude = None
        try:
            longitude = float(row.get("longitude_deg", "")) or None
        except (ValueError, TypeError):
            longitude = None

        cur.execute(
            "INSERT OR REPLACE INTO airports "
            "(icao_code, iata_code, name, city, region, region_code, country, country_code, latitude, longitude, phonic) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (key, iata_code, name, city, region, region_code, country, country_code, latitude, longitude, phonic),
        )

    for code, target in sorted(claims.items()):
        cur.execute("INSERT INTO airport_aliases (alias, ident) VALUES (?, ?)", (code, target))

    conn.commit()
    logger.info(
        "Staged %d airports (%d dropped with no valid identifier, %d identifier collisions), "
        "%d aliases (%d duplicate claims).",
        len(canonical), skipped, contested, len(claims), duplicate_claims,
    )
    return conn


# ---------------------------------------------------------------------------
# Build Redis record
# ---------------------------------------------------------------------------

def build_airport_record(row: sqlite3.Row) -> dict:
    """Build the airport:{icao_code} JSON record from a staged row."""
    record: dict = {"icao_code": row["icao_code"]}
    if row["iata_code"]:
        record["iata_code"] = row["iata_code"]
    record["name"] = row["name"]
    record["city"] = row["city"]
    record["region"] = row["region"]
    record["region_code"] = row["region_code"]
    record["country"] = row["country"]
    record["country_code"] = row["country_code"]
    if row["latitude"] is not None:
        record["latitude"] = row["latitude"]
    if row["longitude"] is not None:
        record["longitude"] = row["longitude"]
    record["phonic"] = row["phonic"]
    return record


# ---------------------------------------------------------------------------
# Write to Redis
# ---------------------------------------------------------------------------

def _ensure_search_index(r: redis_lib.Redis) -> None:
    """Create the airport JSON search index if it does not already exist."""
    try:
        r.ft(AIRPORT_SEARCH_INDEX).info()
    except Exception:
        r.ft(AIRPORT_SEARCH_INDEX).create_index(
            fields=[
                TagField("$.icao_code", as_name="icao_code"),
                TagField("$.iata_code", as_name="iata_code"),
            ],
            definition=IndexDefinition(prefix=["airport:"], index_type=IndexType.JSON),
        )
        logger.info("Created search index %r.", AIRPORT_SEARCH_INDEX)


def write_to_redis(conn: sqlite3.Connection, r: redis_lib.Redis, ttl: int) -> int:
    """Write all staged airport records to Redis. Returns count of records written."""
    cur = conn.cursor()
    cur.execute(
        "SELECT icao_code, iata_code, name, city, region, region_code, country, country_code, "
        "latitude, longitude, phonic FROM airports"
    )
    rows = cur.fetchall()
    logger.info("Writing %d airport records to Redis.", len(rows))

    count = 0
    pipe = r.pipeline()
    for row in rows:
        record = build_airport_record(row)
        key = airport_key(record["icao_code"])
        set_json(pipe, key, record)
        pipe.expire(key, ttl)
        count += 1
        if count % 10000 == 0:
            pipe.execute()
            pipe = r.pipeline()
            logger.info("  ... %d records written.", count)

    pipe.execute()

    aliases = cur.execute("SELECT alias, ident FROM airport_aliases").fetchall()
    for start in range(0, len(aliases), 10000):
        pipe = r.pipeline()
        for alias, ident in aliases[start : start + 10000]:
            pipe.set(airport_alias_key(alias), ident, ex=ttl)
        pipe.execute()
    logger.info("Finished writing %d airport records and %d aliases to Redis.", count, len(aliases))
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
        identifier="SkyFollower_runner_ourairports",
        name="SkyFollower OurAirports Runner",
        model="OurAirports Runner",
        configuration_url="https://brentio.github.io/SkyFollower/runners/ourairports.html",
    )
    publish_register(client, device)
    stats = [
        ("records_imported", "OurAirports Records Imported", "mdi:airport", "total_increasing", None),
        ("last_run_at", "OurAirports Last Run At", "mdi:clock", None, None),
        ("last_run_status", "OurAirports Last Run Status", "mdi:check-circle", None, None),
    ]
    for name, friendly_name, icon, state_class, unit in stats:
        payload: dict = {
            "state_topic": f"{MQTT_ROOT}/statistic/{name}",
            "name": friendly_name,
            "unique_id": f"SkyFollower_runner_ourairports_{name}",
            "object_id": f"SkyFollower_runner_ourairports_{name}",
            "device": device,
            "icon": icon,
        }
        if state_class:
            payload["state_class"] = state_class
        if unit:
            payload["unit_of_measurement"] = unit
        if name == "last_run_at":
            payload["device_class"] = "timestamp"
        client.publish(
            f"homeassistant/sensor/SkyFollower_runner_ourairports_{name}/config",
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

    rc = cfg["redis"]
    r = build_redis_client(rc)

    ttl = ENRICHMENT_TTL_SECONDS

    db_path = "/app/data/staging.db"

    status = "failure"
    records_imported = 0

    try:
        # 1. Download
        csv_text = download_csv(DOWNLOAD_URL)
        regions_map = build_code_name_map(download_csv(REGIONS_DOWNLOAD_URL))
        countries_map = build_code_name_map(download_csv(COUNTRIES_DOWNLOAD_URL))

        # 2. Stage in SQLite
        conn = stage_data(csv_text, db_path, regions_map, countries_map)

        # 3. Write to Redis
        _ensure_search_index(r)
        records_imported = write_to_redis(conn, r, ttl)
        conn.close()

        status = "success"
        logger.info(
            "OurAirports runner completed successfully. Records imported: %d",
            records_imported,
        )

    except Exception as exc:
        logger.error("OurAirports runner failed: %s", exc, exc_info=True)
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
