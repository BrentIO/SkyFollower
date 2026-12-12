# OurAirports

| | |
|---|---|
| **Name** | `ourairports` |
| **Coverage** | Global — airport metadata, not aircraft (different domain from every other data runner) |
| **Data source** | https://davidmegginson.github.io/ourairports-data/airports.csv (+ companion `regions.csv`/`countries.csv` for name resolution, see below) |
| **Format** | CSV (fixed URL) |
| **Run frequency** | Weekly (Monday, 05:10 UTC) |
| **Depends on Mictronics for ICAO hex** | N/A — this runner writes `airport:{icao_code}` records, not aircraft enrichment, and has no relationship to the Mictronics-provided `icao_hex` lookup used by the country aircraft-register runners. |

## How it works

The OurAirports CSV is downloaded whole from a fixed URL (no index page or scraping involved) and parsed with `csv.DictReader`. Each airport is stored under a canonical identifier, held in the record's `icao_code` field: the airport identifier, a four-letter code (e.g. `KATL`) or an FAA local code (e.g. `2J9`, `4A6`). It is the first of these not already another airport's key: the `ident` when it is exactly four letters `[A-Z]`; the `icao_code` column when it is four letters; the `gps_code` column when it is four letters; the `local_code` column when it is non-empty and differs from the `ident` (`K4A6` is stored as `airport:4A6`); the `ident` itself when it is 3 or 4 characters (`2J9`, `00AA`). An airport whose `ident` is a placeholder (e.g. `AU-0539`) is stored under its four-letter `icao_code` or `gps_code` (`YSWS`), and is dropped when it has no usable candidate. Airports whose own `ident` is four letters claim their key first, the rest in sorted-`ident` order, so a contested code goes to the lowest `ident`; the run logs the collision and alias counts. `iata_code` is set only when the airport has its own. Records are staged into a fresh local SQLite database (the file is deleted and recreated on every run) before being bulk-written to Redis in batches of 10,000. Each staged row also gets a computed `phonic` field — a voice-friendly spoken name — via `compute_phonic()`, which supports a host-provided JSON override file for exact per-airport overrides, keyed by the canonical identifier (see below).

Two small companion CSVs — `regions.csv` and `countries.csv`, same host — are also downloaded on every run and turned into `{code: name}` maps (`build_code_name_map()`). `airports.csv`'s `iso_region`/`iso_country` are raw ISO codes with no name column of their own (e.g. `AU-QLD`, `AU`); these maps resolve them to display names (`Queensland`, `Australia`) at stage time. A code with no matching entry in either map (some `iso_region` values are unassigned placeholders, e.g. `US-U-A`) falls back to the raw code rather than going blank.

Aliases are written as plain-string `airport_alias:{code}` keys holding the canonical identifier, with the same 14-day TTL: the 3- or 4-character `ident` and every `icao_code`, `gps_code` and `local_code` value that differs from the key (`airport_alias:K4A6` is `4A6`, `airport_alias:Z13` is `PFZK`). A placeholder `ident` is never aliased, and a code that is itself an airport key is not aliased. When several airports claim one code the first claim wins, `ident` aliases first. The prefix is separate from `airport:` so `idx:airport` never sees these keys. The `us-noaa-awc-metar` runner and the management UI airport lookup use them.

## Columns

| Source column | Imported | Notes |
|---|---|---|
| `ident` | ✅ | The `icao_code` and Redis key when exactly four letters, otherwise the last-resort key when 3 or 4 characters; written as an `airport_alias` when the key differs. A placeholder `ident` is never a key or alias |
| `iata_code` | ✅ | → `iata_code`; omitted from the record if blank |
| `name` | ✅ | → `name`; also used as input to phonic computation |
| `municipality` | ✅ | → `city`; also used as input to phonic computation |
| `iso_region` | ✅ | → `region` (resolved to a name via `regions.csv`, falling back to the raw code if unmatched) and → `region_code` (the raw code, always) |
| `iso_country` | ✅ | → `country` (resolved to a name via `countries.csv`, falling back to the raw code if unmatched) and → `country_code` (the raw code, always) |
| `latitude_deg` | ✅ | → `latitude` (float) |
| `longitude_deg` | ✅ | → `longitude` (float) |
| `id` | ❌ | Present in source; not read by this runner |
| `type` | ❌ | Present in source; not read by this runner |
| `elevation_ft` | ❌ | Present in source; not read by this runner |
| `continent` | ❌ | Present in source; not read by this runner |
| `scheduled_service` | ❌ | Present in source; not read by this runner |
| `icao_code` | ✅ | The key when it is four letters and the `ident` is not; otherwise written as an `airport_alias:{code}` key. Not stored on the airport record under its own name |
| `gps_code` | ✅ | The key when it is four letters and neither the `ident` nor `icao_code` supplies one; otherwise written as an `airport_alias:{code}` key |
| `local_code` | ✅ | Becomes the `icao_code` and Redis key when no four-letter code is available and it differs from the `ident`; otherwise written as an `airport_alias:{code}` key |
| `home_link` | ❌ | Present in source; not read by this runner |
| `wikipedia_link` | ❌ | Present in source; not read by this runner |
| `keywords` | ❌ | Present in source; not read by this runner |

See `specs/data-dictionary.yaml` (`ourairports` entry) for full column semantics and cross-source schema notes.

## Example Output

This runner writes `airport:{icao_code}` records, not aircraft data, so `merge_aircraft.lua` does not apply here. Read a record directly with `JSON.GET`:

```bash
docker run --rm --network host redis:latest redis-cli JSON.GET airport:KATL | python3 -m json.tool --sort-keys --no-ensure-ascii
```

```json
{
    "icao_code": "KATL",
    "name": "Hartsfield-Jackson Atlanta International Airport",
    "city": "Atlanta",
    "region": "Georgia",
    "region_code": "US-GA",
    "country": "United States",
    "country_code": "US",
    "phonic": "Atlanta Hartsfield-Jackson"
}
```

TTL: 14 days (`ENRICHMENT_TTL_SECONDS` in `shared/timing.py`), not operator-configurable.

## Configuration

See [Data Runners](https://github.com/BrentIO/SkyFollower/blob/main/runners/README.md#configuration) for the full list of environment variables every runner reads. This runner writes `airport:{icao_code}` with a fixed 14-day TTL (`ENRICHMENT_TTL_SECONDS` in `shared/timing.py`).

## MQTT

Published once, at the end of a run, to `SkyFollower/runner/ourairports/statistic/{name}` (all retained):

| Topic suffix | Value | Format |
|---|---|---|
| `records_imported` | e.g. `271` | Integer as string |
| `last_run_at` | e.g. `2026-07-07T14:32:01.123456+00:00` | ISO 8601 UTC |
| `last_run_status` | `Success` or `Failure` | String |

Home Assistant autodiscovery configs are also published (retained) to `homeassistant/sensor/SkyFollower_runner_ourairports_{name}/config` for each of the three stats above.

## Phonic Names

Each airport record includes a `phonic` field — a voice-friendly spoken name used by downstream systems for overhead announcements. "International" and "Airport" are stripped from every computed phonic.

### Override file

Copy `config/runners/phonic_overrides.json.example` to
`config/runners/phonic_overrides.json` (relative to `docker-compose.core.yaml`)
and edit it. That directory is mounted onto `/app/config`; the path defaults to
`/app/config/phonic_overrides.json` and can be overridden with the
`OVERRIDES_PATH` environment variable. Mounting the directory (rather than
the file directly) means the override file can be added, edited, or removed
without needing to recreate the container.

**Format:**
```json
{
    "KXXX": "Spoken name exactly as desired",
    "KYYY": "Another override"
}
```

If an airport's ICAO code has an entry in this file, that value is used
verbatim — no stripping or any other processing is applied. The general
algorithm only runs for airports not in the file.

The file is read once each time the runner starts. Changes take effect on
the next run. A missing file is silently ignored.

### General algorithm (no override)

1. If name starts with "Greater" or contains " of ": use name as-is.
2. If city is not present in the airport name: prepend city.
3. If phonic ends with city: move city to the front.
4. Strip trailing `/` or `-` artifacts (common in names like "City/Town Airport").
5. Normalise `/` and `-` to spaces; collapse extra spaces.
6. Strip "International" and "Airport" from the result.
