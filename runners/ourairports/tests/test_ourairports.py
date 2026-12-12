"""
Tests for the OurAirports data runner.

Covers:
- ICAO 4-char filtering
- Phonic name computation (legacy name-cleanup logic + special cases)
- Correct field mapping including the phonic field
- Redis write with correct key, TTL, and JSON content
- MQTT single JSON payload pattern
"""

from __future__ import annotations

import importlib.util
import json
import os
import sqlite3
import sys
import tempfile
from unittest.mock import MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Module import helper
# ---------------------------------------------------------------------------

_HERE = os.path.dirname(os.path.abspath(__file__))
_RUNNER_DIR = os.path.dirname(_HERE)          # runners/ourairports/
_REPO_ROOT = os.path.abspath(os.path.join(_RUNNER_DIR, "..", ".."))

if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)


def _load_main():
    spec = importlib.util.spec_from_file_location(
        "ourairports_main",
        os.path.join(_RUNNER_DIR, "main.py"),
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules["ourairports_main"] = mod
    spec.loader.exec_module(mod)
    return mod


_mod = _load_main()


is_valid_icao = _mod.is_valid_icao
compute_phonic = _mod.compute_phonic
build_airport_record = _mod.build_airport_record
build_code_name_map = _mod.build_code_name_map
stage_data = _mod.stage_data
write_to_redis = _mod.write_to_redis
publish_completion_stats = _mod.publish_completion_stats
REDIS_TTL = _mod.ENRICHMENT_TTL_SECONDS
MQTT_ROOT = _mod.MQTT_ROOT


# ---------------------------------------------------------------------------
# Sample CSV data
# ---------------------------------------------------------------------------

_CSV_HEADER = (
    "id,ident,type,name,latitude_deg,longitude_deg,elevation_ft,"
    "continent,iso_country,iso_region,municipality,scheduled_service,"
    "icao_code,gps_code,iata_code,local_code,home_link,wikipedia_link,keywords"
)


def _make_csv(*rows: dict) -> str:
    """Build a minimal CSV string from a list of row dicts."""
    lines = [_CSV_HEADER]
    for row in rows:
        lines.append(
            f"{row.get('id', '1')},"
            f"{row.get('ident', 'KJFK')},"
            f"{row.get('type', 'large_airport')},"
            f"\"{row.get('name', 'Test Airport')}\","
            f"{row.get('latitude_deg', '40.6413')},"
            f"{row.get('longitude_deg', '-73.7781')},"
            f"{row.get('elevation_ft', '13')},"
            f"{row.get('continent', 'NA')},"
            f"{row.get('iso_country', 'US')},"
            f"{row.get('iso_region', 'US-NY')},"
            f"{row.get('municipality', 'New York')},"
            f"{row.get('scheduled_service', 'yes')},"
            f"{row.get('icao_code', '')},"
            f"{row.get('gps_code', row.get('ident', 'KJFK'))},"
            f"{row.get('iata_code', 'JFK')},"
            f"{row.get('local_code', '')},"
            f",,,"
        )
    return "\n".join(lines)


SAMPLE_CSV = _make_csv(
    {"id": "1", "ident": "KJFK", "name": "John F Kennedy International Airport",
     "latitude_deg": "40.6413", "longitude_deg": "-73.7781", "elevation_ft": "13",
     "iso_country": "US", "municipality": "New York", "type": "large_airport"},
    {"id": "2", "ident": "EGLL", "name": "London Heathrow Airport",
     "latitude_deg": "51.4706", "longitude_deg": "-0.4619", "elevation_ft": "83",
     "iso_country": "GB", "municipality": "London", "type": "large_airport"},
    # 3-char local code — kept
    {"id": "3", "ident": "2J9", "iata_code": "", "name": "Quincy Municipal Airport",
     "latitude_deg": "30.5978", "longitude_deg": "-84.5565", "elevation_ft": "211",
     "iso_country": "US", "municipality": "Quincy", "type": "small_airport"},
    # 5-char ident — should be skipped
    {"id": "4", "ident": "KJFKX", "name": "Too Long",
     "latitude_deg": "40.6413", "longitude_deg": "-73.7781", "elevation_ft": "13",
     "iso_country": "US", "municipality": "New York", "type": "large_airport"},
    # 1-char ident — should be skipped
    {"id": "5", "ident": "K", "name": "Way Too Short",
     "latitude_deg": "40.6413", "longitude_deg": "-73.7781", "elevation_ft": "13",
     "iso_country": "US", "municipality": "New York", "type": "large_airport"},
)


# Minimal regions.csv / countries.csv fixtures matching the real column set;
# only code/name matter to build_code_name_map.
SAMPLE_REGIONS_CSV = (
    "id,code,local_code,name,continent,iso_country,wikipedia_link,keywords\n"
    '1,US-NY,NY,"New York",NA,US,,\n'
    '2,AU-QLD,QLD,"Queensland",OC,AU,,\n'
    '3,PA-8,8,"Panamá",NA,PA,,\n'
)

SAMPLE_COUNTRIES_CSV = (
    "id,code,name,continent,wikipedia_link,keywords\n"
    '1,US,"United States",NA,,\n'
    '2,AU,"Australia",OC,,\n'
    '3,PA,"Panama",NA,,\n'
)


# ---------------------------------------------------------------------------
# Tests: is_valid_icao (4-char filter)
# ---------------------------------------------------------------------------

class TestIsValidIcao:
    def test_4_char_valid(self):
        assert is_valid_icao("KJFK") is True

    def test_3_char_valid(self):
        assert is_valid_icao("2J9") is True

    def test_5_char_invalid(self):
        assert is_valid_icao("KJFKX") is False

    def test_empty_invalid(self):
        assert is_valid_icao("") is False

    def test_1_char_invalid(self):
        assert is_valid_icao("K") is False

    def test_4_char_with_whitespace(self):
        assert is_valid_icao("KJFK") is True



# ---------------------------------------------------------------------------
# Tests: overrides file path resolution
# ---------------------------------------------------------------------------

class TestOverridesPath:
    def test_defaults_to_config_dir(self):
        # Lives in a mounted *directory*, not a single-file mount --
        # see docker-compose.core.yaml for why.
        assert _mod._OVERRIDES_PATH == "/app/config/phonic_overrides.json"

    def test_respects_overrides_path_env_var(self, tmp_path):
        override_file = tmp_path / "custom_overrides.json"
        override_file.write_text(json.dumps({"KXYZ": "Custom Name"}))
        with patch.dict(os.environ, {"OVERRIDES_PATH": str(override_file)}):
            fresh_mod = _load_main()
        assert fresh_mod._OVERRIDES_PATH == str(override_file)
        assert fresh_mod._PHONIC_OVERRIDES == {"KXYZ": "Custom Name"}

    def test_missing_file_at_custom_path_silently_ignored(self, tmp_path):
        override_file = tmp_path / "does_not_exist.json"
        with patch.dict(os.environ, {"OVERRIDES_PATH": str(override_file)}):
            fresh_mod = _load_main()
        assert fresh_mod._PHONIC_OVERRIDES == {}

    def test_missing_parent_directory_silently_ignored(self, tmp_path):
        # Covers the case where nothing is mounted at /app/config at all
        # (e.g. a bare `docker run` without the compose volume).
        override_file = tmp_path / "nonexistent-dir" / "phonic_overrides.json"
        with patch.dict(os.environ, {"OVERRIDES_PATH": str(override_file)}):
            fresh_mod = _load_main()
        assert fresh_mod._PHONIC_OVERRIDES == {}


# ---------------------------------------------------------------------------
# Tests: compute_phonic
# ---------------------------------------------------------------------------

class TestComputePhonic:
    def test_international_airport_always_stripped(self):
        p = compute_phonic("KJFK", "John F Kennedy International Airport", "New York")
        assert "International" not in p
        assert "Airport" not in p

    def test_airport_stripped_even_when_city_not_in_name(self):
        p = compute_phonic("KOPF", "Opa-locka Executive Airport", "Miami")
        assert "Airport" not in p
        assert p.startswith("Miami")

    def test_json_override_returned_verbatim(self):
        # Patch the module-level dict so tests don't depend on the file on disk.
        original = _mod._PHONIC_OVERRIDES.copy()
        _mod._PHONIC_OVERRIDES["KTST"] = "Test Verbatim"
        try:
            p = compute_phonic("KTST", "Test International Airport", "Test City")
            assert p == "Test Verbatim"
        finally:
            _mod._PHONIC_OVERRIDES.clear()
            _mod._PHONIC_OVERRIDES.update(original)

    def test_json_override_no_stripping_applied(self):
        # Value in JSON file is returned as-is; stripping is NOT applied.
        original = _mod._PHONIC_OVERRIDES.copy()
        _mod._PHONIC_OVERRIDES["KTST"] = "Keep International Airport"
        try:
            p = compute_phonic("KTST", "Anything International Airport", "City")
            assert p == "Keep International Airport"
        finally:
            _mod._PHONIC_OVERRIDES.clear()
            _mod._PHONIC_OVERRIDES.update(original)

    def test_greater_prefix_stripped(self):
        p = compute_phonic("KCVG", "Greater Cincinnati/Northern Kentucky International Airport", "Covington")
        assert p.startswith("Greater")
        assert "International" not in p
        assert "Airport" not in p

    def test_city_in_name_no_duplication(self):
        p = compute_phonic("KIAD", "Washington Dulles International Airport", "Dulles")
        assert "Dulles Dulles" not in p
        assert "International" not in p
        assert "Airport" not in p

    def test_double_spaces_removed(self):
        p = compute_phonic("KTST", "Test International Airport", "Test")
        assert "  " not in p

    def test_empty_name_returns_empty(self):
        assert compute_phonic("KTST", "", "City") == ""


# ---------------------------------------------------------------------------
# Tests: stage_data (4-char filter + field mapping)
# ---------------------------------------------------------------------------

class TestStageData:
    def test_only_4char_icao_imported(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(SAMPLE_CSV, os.path.join(tmpdir, "staging.db"))
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM airports")
            assert cur.fetchone()[0] == 3
            conn.close()

    def test_3char_local_code_kept_without_iata(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(SAMPLE_CSV, os.path.join(tmpdir, "staging.db"))
            cur = conn.cursor()
            cur.execute("SELECT * FROM airports WHERE icao_code = '2J9'")
            row = cur.fetchone()
            assert row["name"] == "Quincy Municipal Airport"
            assert row["iata_code"] is None
            assert build_airport_record(row)["icao_code"] == "2J9"
            assert "iata_code" not in build_airport_record(row)
            conn.close()

    def test_5char_ident_excluded(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(SAMPLE_CSV, os.path.join(tmpdir, "staging.db"))
            cur = conn.cursor()
            cur.execute("SELECT icao_code FROM airports WHERE icao_code = 'KJFKX'")
            assert cur.fetchone() is None
            conn.close()

    def test_field_mapping_kjfk(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(SAMPLE_CSV, os.path.join(tmpdir, "staging.db"))
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("SELECT * FROM airports WHERE icao_code = 'KJFK'")
            row = cur.fetchone()
            assert row["icao_code"] == "KJFK"
            assert row["name"] == "John F Kennedy International Airport"
            assert row["city"] == "New York"
            assert row["region"] == "US-NY"
            assert row["country"] == "US"
            assert row["phonic"] is not None
            assert "International" not in row["phonic"]
            conn.close()

    def test_phonic_stored_in_staging(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(SAMPLE_CSV, os.path.join(tmpdir, "staging.db"))
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("SELECT phonic FROM airports WHERE icao_code = 'EGLL'")
            row = cur.fetchone()
            assert row["phonic"] is not None
            assert "Airport" not in row["phonic"]
            conn.close()

    def test_icao_code_uppercased(self):
        csv_text = _make_csv({"id": "1", "ident": "kjfk", "name": "Test",
                              "iso_country": "US", "municipality": "City"})
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(csv_text, os.path.join(tmpdir, "staging.db"))
            cur = conn.cursor()
            cur.execute("SELECT icao_code FROM airports")
            row = cur.fetchone()
            assert row[0] == "KJFK"
            conn.close()

    def test_empty_municipality_stored_as_null(self):
        csv_text = _make_csv({"id": "1", "ident": "KTST", "name": "Test",
                              "iso_country": "US", "municipality": ""})
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(csv_text, os.path.join(tmpdir, "staging.db"))
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("SELECT city FROM airports WHERE icao_code = 'KTST'")
            row = cur.fetchone()
            assert row["city"] is None
            conn.close()

    def test_no_maps_leaves_raw_iso_codes(self):
        """Without regions_map/countries_map (the default), region/country
        stay the raw ISO codes -- same as before this feature existed."""
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(SAMPLE_CSV, os.path.join(tmpdir, "staging.db"))
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("SELECT region, country FROM airports WHERE icao_code = 'KJFK'")
            row = cur.fetchone()
            assert row["region"] == "US-NY"
            assert row["country"] == "US"
            conn.close()

    def test_regions_and_countries_resolved_to_names(self):
        """MPTO/YBCS-style resolution -- the issue's own acceptance-criteria
        examples, using AU-QLD/AU (Queensland/Australia) since SAMPLE_CSV
        already carries a US/GB pair; this test supplies its own row."""
        csv_text = _make_csv({
            "id": "1", "ident": "YBCS", "name": "Cairns Airport",
            "iso_country": "AU", "iso_region": "AU-QLD", "municipality": "Cairns",
        })
        regions_map = build_code_name_map(SAMPLE_REGIONS_CSV)
        countries_map = build_code_name_map(SAMPLE_COUNTRIES_CSV)
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(csv_text, os.path.join(tmpdir, "staging.db"), regions_map, countries_map)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute(
                "SELECT region, region_code, country, country_code FROM airports WHERE icao_code = 'YBCS'"
            )
            row = cur.fetchone()
            assert row["region"] == "Queensland"
            assert row["region_code"] == "AU-QLD"
            assert row["country"] == "Australia"
            assert row["country_code"] == "AU"
            conn.close()

    def test_unmatched_region_code_falls_back_to_raw_code(self):
        """An iso_region with no regions.csv entry (e.g. an unassigned
        placeholder like 'US-U-A') keeps the raw code, not blank/error."""
        csv_text = _make_csv({
            "id": "1", "ident": "KTST", "name": "Test",
            "iso_country": "ZZ", "iso_region": "US-U-A", "municipality": "Nowhere",
        })
        regions_map = build_code_name_map(SAMPLE_REGIONS_CSV)
        countries_map = build_code_name_map(SAMPLE_COUNTRIES_CSV)
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(csv_text, os.path.join(tmpdir, "staging.db"), regions_map, countries_map)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("SELECT region, country FROM airports WHERE icao_code = 'KTST'")
            row = cur.fetchone()
            assert row["region"] == "US-U-A"
            assert row["country"] == "ZZ"
            conn.close()

    def test_empty_iso_region_stays_none_not_raw_code_lookup(self):
        csv_text = _make_csv({
            "id": "1", "ident": "KTST", "name": "Test",
            "iso_country": "US", "iso_region": "", "municipality": "Nowhere",
        })
        regions_map = build_code_name_map(SAMPLE_REGIONS_CSV)
        countries_map = build_code_name_map(SAMPLE_COUNTRIES_CSV)
        with tempfile.TemporaryDirectory() as tmpdir:
            conn = stage_data(csv_text, os.path.join(tmpdir, "staging.db"), regions_map, countries_map)
            conn.row_factory = sqlite3.Row
            cur = conn.cursor()
            cur.execute("SELECT region, region_code FROM airports WHERE icao_code = 'KTST'")
            row = cur.fetchone()
            assert row["region"] is None
            assert row["region_code"] is None
            conn.close()


# ---------------------------------------------------------------------------
# Tests: build_code_name_map
# ---------------------------------------------------------------------------

class TestBuildCodeNameMap:
    def test_regions_csv_parsed(self):
        result = build_code_name_map(SAMPLE_REGIONS_CSV)
        assert result["AU-QLD"] == "Queensland"
        assert result["PA-8"] == "Panamá"
        assert result["US-NY"] == "New York"

    def test_countries_csv_parsed(self):
        result = build_code_name_map(SAMPLE_COUNTRIES_CSV)
        assert result["AU"] == "Australia"
        assert result["PA"] == "Panama"
        assert result["US"] == "United States"

    def test_unknown_code_absent_from_map(self):
        result = build_code_name_map(SAMPLE_COUNTRIES_CSV)
        assert "ZZ" not in result

    def test_row_missing_code_or_name_skipped(self):
        csv_text = "id,code,name,continent,wikipedia_link,keywords\n1,,\"No Code\",NA,,\n2,ZZ,,NA,,\n"
        result = build_code_name_map(csv_text)
        assert result == {}


# ---------------------------------------------------------------------------
# Tests: build_airport_record
# ---------------------------------------------------------------------------

class TestBuildAirportRecord:
    def _row(self, icao_code="KJFK", name="JFK", city="New York",
             region="New York", region_code="US-NY", country="United States", country_code="US",
             phonic="Kennedy", iata_code=None, latitude=None, longitude=None):
        # Returns a dict that behaves like sqlite3.Row for field access
        return {
            "icao_code": icao_code,
            "name": name,
            "city": city,
            "region": region,
            "region_code": region_code,
            "country": country,
            "country_code": country_code,
            "phonic": phonic,
            "iata_code": iata_code,
            "latitude": latitude,
            "longitude": longitude,
        }

    def test_all_fields_present(self):
        row = self._row()
        record = build_airport_record(row)
        assert set(record.keys()) == {
            "icao_code", "name", "city", "region", "region_code", "country", "country_code", "phonic",
        }

    def test_field_values(self):
        row = self._row()
        record = build_airport_record(row)
        assert record["icao_code"] == "KJFK"
        assert record["name"] == "JFK"
        assert record["city"] == "New York"
        assert record["region"] == "New York"
        assert record["region_code"] == "US-NY"
        assert record["country"] == "United States"
        assert record["country_code"] == "US"
        assert record["phonic"] == "Kennedy"

    def test_iata_code_included_when_present(self):
        row = self._row(iata_code="JFK")
        record = build_airport_record(row)
        assert record["iata_code"] == "JFK"

    def test_iata_code_omitted_when_falsy(self):
        row = self._row(iata_code="")
        record = build_airport_record(row)
        assert "iata_code" not in record

    def test_lat_lon_included_when_present(self):
        row = self._row(latitude=40.6398, longitude=-73.7789)
        record = build_airport_record(row)
        assert record["latitude"] == 40.6398
        assert record["longitude"] == -73.7789

    def test_lat_lon_omitted_when_none(self):
        row = self._row()
        record = build_airport_record(row)
        assert "latitude" not in record
        assert "longitude" not in record


# ---------------------------------------------------------------------------
# Tests: Redis key construction
# ---------------------------------------------------------------------------

class TestRedisKeys:
    def test_airport_key_format(self):
        from shared.redis_keys import airport_key
        assert airport_key("kjfk") == "airport:KJFK"

    def test_airport_key_already_upper(self):
        from shared.redis_keys import airport_key
        assert airport_key("KJFK") == "airport:KJFK"

    def test_airport_key_lowercase_input(self):
        from shared.redis_keys import airport_key
        assert airport_key("egll") == "airport:EGLL"


# ---------------------------------------------------------------------------
# Tests: write_to_redis
# ---------------------------------------------------------------------------

class TestAliases:
    def _stage(self, *rows):
        tmp = tempfile.mkdtemp()
        conn = stage_data(_make_csv(*rows), os.path.join(tmp, "s.db"))
        return {r["alias"]: r["ident"] for r in conn.execute("SELECT alias, ident FROM airport_aliases")}

    def test_gps_and_icao_codes_alias_to_ident(self):
        aliases = self._stage(
            {"id": "1", "ident": "Z13", "gps_code": "PFZK", "iata_code": "", "iso_country": "US"},
            {"id": "2", "ident": "SVS", "icao_code": "PFSV", "gps_code": "PFSV", "iata_code": ""},
            {"id": "3", "ident": "KGX", "icao_code": "PAGX", "gps_code": "KGX", "iata_code": ""},
        )
        assert aliases == {"PFZK": "Z13", "PFSV": "SVS", "PAGX": "KGX"}

    def test_both_codes_aliased_when_different(self):
        aliases = self._stage({"ident": "AB1", "icao_code": "PAAA", "gps_code": "PBBB", "iata_code": ""})
        assert aliases == {"PAAA": "AB1", "PBBB": "AB1"}

    def test_local_code_of_four_letter_ident_aliases_to_it(self):
        aliases = self._stage({"ident": "KATL", "local_code": "ATL", "gps_code": "KATL", "iata_code": ""})
        assert aliases == {"ATL": "KATL"}

    def test_local_code_that_is_an_airport_key_not_aliased(self):
        aliases = self._stage(
            {"id": "1", "ident": "2J9", "local_code": "2J9", "iata_code": ""},
            {"id": "2", "ident": "KABC", "local_code": "2J9", "iata_code": ""},
        )
        assert aliases == {}

    def test_rekeyed_airport_local_code_is_its_key_not_an_alias(self):
        aliases = self._stage({"ident": "K4A6", "local_code": "4A6", "gps_code": "K4A6", "iata_code": ""})
        assert aliases == {"K4A6": "4A6"}

    def test_local_code_duplicate_claim_lowest_ident_wins(self):
        rows = [
            {"id": "1", "ident": "KZBB", "local_code": "ZZ9", "iata_code": ""},
            {"id": "2", "ident": "KZAA", "gps_code": "ZZ9", "iata_code": ""},
        ]
        assert self._stage(*rows) == {"ZZ9": "KZAA"}

    def test_code_equal_to_ident_or_real_airport_not_aliased(self):
        aliases = self._stage(
            {"id": "1", "ident": "KJFK", "gps_code": "KJFK"},
            {"id": "2", "ident": "ZZ1", "gps_code": "KJFK", "iata_code": ""},
        )
        assert aliases == {}

    def test_duplicate_claim_lowest_ident_wins(self):
        rows = [
            {"id": "1", "ident": "ZB2", "gps_code": "PXXX", "iata_code": ""},
            {"id": "2", "ident": "ZA1", "gps_code": "PXXX", "iata_code": ""},
        ]
        assert self._stage(*rows) == {"PXXX": "ZA1"}
        assert self._stage(*reversed(rows)) == {"PXXX": "ZA1"}

    def _staged(self, *rows):
        tmp = tempfile.mkdtemp()
        conn = stage_data(_make_csv(*rows), os.path.join(tmp, "s.db"))
        airports = {r["icao_code"]: r["name"] for r in conn.execute("SELECT icao_code, name FROM airports")}
        aliases = {r["alias"]: r["ident"] for r in conn.execute("SELECT alias, ident FROM airport_aliases")}
        return airports, aliases

    def test_local_code_becomes_key_and_ident_is_alias(self):
        airports, aliases = self._staged(
            {"id": "1", "ident": "K4A6", "name": "Scottsboro", "local_code": "4A6", "gps_code": "K4A6", "iata_code": ""},
            {"id": "2", "ident": "K00C", "name": "Other", "local_code": "00C", "gps_code": "K00C", "iata_code": ""},
        )
        assert set(airports) == {"4A6", "00C"}
        assert aliases == {"K4A6": "4A6", "K00C": "00C"}

    def test_four_letter_ident_never_rekeyed(self):
        airports, aliases = self._staged({"ident": "KATL", "local_code": "ATL", "gps_code": "KATL", "iata_code": ""})
        assert set(airports) == {"KATL"} and aliases == {"ATL": "KATL"}

    def test_ident_without_local_code_keeps_key(self):
        airports, _ = self._staged(
            {"id": "1", "ident": "2J9", "iata_code": ""},
            {"id": "2", "ident": "00AA", "iata_code": ""},
        )
        assert set(airports) == {"2J9", "00AA"}

    def test_gps_alias_points_at_canonical_key(self):
        _, aliases = self._staged({"ident": "Z13", "local_code": "Z13", "gps_code": "PFZK", "iata_code": ""})
        assert aliases == {"PFZK": "Z13"}
        _, aliases = self._staged({"ident": "K4A6", "local_code": "4A6", "gps_code": "KXXX", "iata_code": ""})
        assert aliases == {"K4A6": "4A6", "KXXX": "4A6"}

    def test_local_code_collision_lowest_ident_wins(self):
        rows = [
            {"id": "1", "ident": "K4A6", "name": "First", "local_code": "4A6", "iata_code": ""},
            {"id": "2", "ident": "X4A6", "name": "Second", "local_code": "4A6", "iata_code": ""},
        ]
        for order in (rows, rows[::-1]):
            airports, aliases = self._staged(*order)
            assert airports == {"4A6": "First", "X4A6": "Second"}
            assert aliases == {"K4A6": "4A6"}

    def test_local_code_equal_to_another_ident_not_used(self):
        airports, _ = self._staged(
            {"id": "1", "ident": "K4A6", "name": "A", "local_code": "2J9", "iata_code": ""},
            {"id": "2", "ident": "2J9", "name": "B", "iata_code": ""},
        )
        assert airports == {"K4A6": "A", "2J9": "B"}

    def test_alias_written_as_plain_string_with_ttl(self):
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript(_mod._SCHEMA)
        conn.execute("INSERT INTO airport_aliases VALUES ('PFZK', 'Z13')")
        r = MagicMock()
        pipe = r.pipeline.return_value
        write_to_redis(conn, r, REDIS_TTL)
        pipe.set.assert_called_once_with("airport_alias:PFZK", "Z13", ex=REDIS_TTL)


class TestWriteToRedis:
    def _make_db(self) -> sqlite3.Connection:
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript(_mod._SCHEMA)
        conn.execute(
            "INSERT INTO airports (icao_code, name, city, region, country, phonic) "
            "VALUES ('KJFK', 'John F Kennedy International Airport', "
            "'New York', 'US-NY', 'US', 'Kennedy')"
        )
        conn.execute(
            "INSERT INTO airports (icao_code, name, city, region, country, phonic) "
            "VALUES ('EGLL', 'London Heathrow Airport', "
            "'London', 'GB-ENG', 'GB', 'London Heathrow')"
        )
        conn.commit()
        return conn

    def _mock_redis(self):
        r = MagicMock()
        pipe = MagicMock()
        pipe_json = MagicMock()
        r.pipeline.return_value = pipe
        pipe.json.return_value = pipe_json
        pipe.execute.return_value = []
        return r, pipe, pipe_json

    def test_count_matches_airports(self):
        conn = self._make_db()
        r, _, _ = self._mock_redis()
        assert write_to_redis(conn, r, REDIS_TTL) == 2
        conn.close()

    def test_airport_key_written(self):
        conn = self._make_db()
        r, _, pipe_json = self._mock_redis()
        write_to_redis(conn, r, REDIS_TTL)
        keys = [c.args[0] for c in pipe_json.set.call_args_list]
        assert "airport:KJFK" in keys
        assert "airport:EGLL" in keys
        conn.close()

    def test_correct_ttl(self):
        conn = self._make_db()
        r, pipe, _ = self._mock_redis()
        write_to_redis(conn, r, REDIS_TTL)
        assert len(pipe.expire.call_args_list) == 2
        for c in pipe.expire.call_args_list:
            assert c.args[1] == REDIS_TTL
        conn.close()

    def test_value_is_valid_json_with_phonic(self):
        conn = self._make_db()
        r, _, pipe_json = self._mock_redis()
        write_to_redis(conn, r, REDIS_TTL)
        for c in pipe_json.set.call_args_list:
            record = c.args[2]
            assert "icao_code" in record
            assert "phonic" in record
        conn.close()

    def test_correct_record_content(self):
        conn = self._make_db()
        r, _, pipe_json = self._mock_redis()
        write_to_redis(conn, r, REDIS_TTL)
        calls_by_key = {c.args[0]: c.args[2] for c in pipe_json.set.call_args_list}
        kjfk = calls_by_key["airport:KJFK"]
        assert kjfk["icao_code"] == "KJFK"
        assert kjfk["name"] == "John F Kennedy International Airport"
        assert kjfk["city"] == "New York"
        assert kjfk["region"] == "US-NY"
        assert kjfk["country"] == "US"
        assert kjfk["phonic"] == "Kennedy"
        conn.close()

    def test_null_fields_omitted_from_written_record(self):
        # city is nullable in the staging schema (e.g. no municipality in source data).
        # The record dict actually handed to the mocked RedisJSON `.set(...)` call must
        # omit the "city" key entirely rather than carry it with a None value.
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript(_mod._SCHEMA)
        conn.execute(
            "INSERT INTO airports (icao_code, name, city, region, country, phonic) "
            "VALUES ('KTST', 'Test Airport', NULL, 'US-NY', 'US', 'Test')"
        )
        conn.commit()

        r = MagicMock()
        pipe = MagicMock()
        pipe_json = MagicMock()
        r.pipeline.return_value = pipe
        pipe.json.return_value = pipe_json
        pipe.execute.return_value = []

        write_to_redis(conn, r, REDIS_TTL)

        records = {c.args[0]: c.args[2] for c in pipe_json.set.call_args_list}
        assert "city" not in records["airport:KTST"]
        conn.close()


# ---------------------------------------------------------------------------
# Tests: MQTT completion stats — per-stat retained topic pattern
# ---------------------------------------------------------------------------

class TestMqttCompletionStats:
    _base_topic = f"{MQTT_ROOT}/statistic"

    def _setup_mock_client(self):
        mock_client = MagicMock()

        def fake_connect(host, port, keepalive):
            mock_client.on_connect(mock_client, None, None, 0, None)

        mock_client.connect.side_effect = fake_connect
        return mock_client

    def test_publishes_records_imported(self):
        cfg = {"mqtt": {"host": "localhost", "port": 1883}}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            with patch("time.sleep"):
                publish_completion_stats(cfg, 42, "success")
        topics = [c.args[0] for c in mc.publish.call_args_list]
        assert f"{self._base_topic}/records_imported" in topics

    def test_records_imported_value(self):
        cfg = {"mqtt": {"host": "localhost", "port": 1883}}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            with patch("time.sleep"):
                publish_completion_stats(cfg, 77, "success")
        calls = {c.args[0]: c.args[1] for c in mc.publish.call_args_list
                 if not c.args[0].startswith("homeassistant/")}
        assert calls[f"{self._base_topic}/records_imported"] == "77"

    def test_last_run_at_present(self):
        cfg = {"mqtt": {"host": "localhost", "port": 1883}}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            with patch("time.sleep"):
                publish_completion_stats(cfg, 77, "success")
        topics = [c.args[0] for c in mc.publish.call_args_list]
        assert f"{self._base_topic}/last_run_at" in topics

    def test_failure_status_published(self):
        cfg = {"mqtt": {"host": "localhost", "port": 1883}}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            with patch("time.sleep"):
                publish_completion_stats(cfg, 0, "failure")
        calls = {c.args[0]: c.args[1] for c in mc.publish.call_args_list
                 if not c.args[0].startswith("homeassistant/")}
        assert calls[f"{self._base_topic}/last_run_status"] == "Failure"

    def test_stat_topics_retained(self):
        cfg = {"mqtt": {"host": "localhost", "port": 1883}}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            with patch("time.sleep"):
                publish_completion_stats(cfg, 42, "success")
        stat_calls = [c for c in mc.publish.call_args_list
                      if c.args[0].startswith(self._base_topic)]
        assert len(stat_calls) == 3
        for call in stat_calls:
            assert call.kwargs.get("retain") is True

    def test_no_mqtt_config_skips(self):
        cfg = {}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            publish_completion_stats(cfg, 0, "success")
        mc.connect.assert_not_called()

    def test_blank_host_skips_without_crashing(self):
        """mqtt_config() returns {"host": ""} rather than None/{} when MQTT is
        unset, so a bare `if not mc` check misses it and crashes on
        None.on_connect. Must not raise."""
        cfg = {"mqtt": {"host": "", "port": 1883, "username": "", "password": ""}}
        publish_completion_stats(cfg, 0, "success")

    def test_ha_autodiscovery_uses_direct_state_topic(self):
        cfg = {"mqtt": {"host": "localhost", "port": 1883}}
        mc = self._setup_mock_client()
        with patch("ourairports_main.mqtt.Client", return_value=mc):
            with patch("time.sleep"):
                publish_completion_stats(cfg, 100, "success")
        ha_calls = [c for c in mc.publish.call_args_list
                    if c.args[0].startswith("homeassistant/")]
        assert len(ha_calls) == 3
        for call in ha_calls:
            cfg_payload = json.loads(call.args[1])
            assert "value_template" not in cfg_payload
            assert cfg_payload["state_topic"].startswith(self._base_topic)
            assert call.kwargs.get("retain") is True
