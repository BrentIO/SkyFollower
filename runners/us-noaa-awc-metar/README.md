# US 🇺🇸 NOAA Aviation Weather METAR

| | |
|---|---|
| **Name** | `us-noaa-awc-metar` |
| **Coverage** | Worldwide — the file covers every station the Aviation Weather Center receives; the `us-` prefix marks the US-government source, like `us-faa-registry` |
| **Data source** | https://aviationweather.gov/data/cache/metars.cache.csv.gz |
| **Format** | gzipped CSV (fixed URL) |
| **Run frequency** | Every 15 minutes, at minutes 7, 22, 37 and 52 of each hour |
| **Depends on Mictronics for ICAO hex** | N/A — this runner writes `metar:{icao}` weather records, not aircraft enrichment |

## How it works

The cache file is downloaded whole, decompressed and parsed before anything is written to Redis. The latest report per station is kept; there is no radius filter, so every station with a usable location is stored. The repeated `sky_cover` / `cloud_base_ft_agl` column pairs are read by position into a `clouds` list, a variable wind (`VRB`) drops the direction the file reports as 0, and `CAVOK` / `CLR` / `SKC` in the raw report are surfaced as `sky_clear` because the file leaves `sky_cover` blank for them.

Each report is written to `metar:{icao}` as JSON with a 90-minute TTL (`METAR_TTL_SECONDS` in `shared/timing.py`) that every run resets. The stations are also added to the `metar:stations` geo index, which is built in a temporary key and renamed over the live one so it holds exactly the stations in the latest file and is never seen half-written. It carries the same 90-minute TTL, so a runner that stops succeeding takes the index down with the reports. A station that stops reporting leaves the index on the next run and its own key expires within 90 minutes. Rows without a station id, observation time, or valid coordinates (the file uses `-99.99` as a placeholder) are skipped.

Station ids are normalized once, at store time, in this order:

1. If `airport:{station id}` exists, the report is stored as reported.
2. Otherwise, if `airport_alias:{station id}` exists and points at an existing airport, the report is stored under that airport's ident. For example `PFZK` is stored as `metar:Z13`.
3. Otherwise, for a 4-character id starting with `K`, if `airport:{id without the K}` exists, the report is stored under the code without the K. For example `K2J9` is stored as `metar:2J9`.
4. Otherwise the report is stored as reported.

Under the normalized code the record's `station_id` and the geo member are the same code, and the raw text is left as reported. A `K` is never added. The airport and alias keys are read from the same Redis in batches, only for stations lacking an airport of their own id; on a fresh install before the `ourairports` runner has run, stations are stored as reported and correct themselves on a later run.

These keys are separate from `airport:{icao}` and never written into it. Station names are not stored; read them from the merged `airport:{icao}` record.

A failed or unreadable download — an HTTP error, a file missing expected columns, or a file with no reports — writes nothing, leaves existing keys to expire on their own, publishes a `Failure` status over MQTT and exits non-zero.

## Columns

| Source column | Imported | Notes |
|---|---|---|
| `station_id` | ✅ | → `station_id`; the Redis key suffix and geo member |
| `raw_text` | ✅ | → `raw` |
| `observation_time` | ✅ | → `observed_at` (epoch seconds) |
| `latitude` / `longitude` | ✅ | → `lat` / `lon`; the geo coordinates |
| `flight_category` | ✅ | `VFR`, `MVFR`, `IFR` or `LIFR`; omitted for any other value |
| `wind_dir_degrees` | ✅ | → `wind_dir_deg`; omitted when the wind is variable |
| `wind_speed_kt` / `wind_gust_kt` | ✅ | → `wind_speed_kt` / `wind_gust_kt` |
| `visibility_statute_mi` | ✅ | → `visibility_sm` (string, e.g. `10+`) |
| `wx_string` | ✅ | → `weather` |
| `sky_cover` / `cloud_base_ft_agl` | ✅ | Repeated column pairs → `clouds[]` of `{cover, base_ft}` |
| `temp_c` / `dewpoint_c` | ✅ | → `temperature_c` / `dewpoint_c` |
| `altim_in_hg` | ✅ | → `altimeter_inhg` |
| all other columns | ❌ | Present in source; not read by this runner |

See `specs/data-dictionary.yaml` (`noaa_awc_metar` source and `metar` record) for full column semantics.

## Example Output

```bash
docker run --rm --network host redis:latest redis-cli JSON.GET metar:KATL | python3 -m json.tool --sort-keys --no-ensure-ascii
```

```json
{
    "altimeter_inhg": 30.25,
    "clouds": [
        {"base_ft": 11000, "cover": "FEW"},
        {"base_ft": 14000, "cover": "BKN"},
        {"base_ft": 20000, "cover": "BKN"}
    ],
    "dewpoint_c": -1.7,
    "flight_category": "VFR",
    "lat": 33.6297,
    "lon": -84.4422,
    "observed_at": 1797101520.0,
    "raw": "METAR KATL 121852Z 15008KT 10SM FEW110 BKN140 BKN200 12/M02 A3025 RMK AO2 SLP246 VIRGA OHD-SE-SW-W T01171017 $",
    "station_id": "KATL",
    "temperature_c": 11.7,
    "visibility_sm": "10+",
    "wind_dir_deg": 150,
    "wind_speed_kt": 8
}
```

Nearest stations to a point, in one command:

```bash
redis-cli GEOSEARCH metar:stations FROMLONLAT -84.44 33.63 BYRADIUS 100 mi ASC WITHDIST COUNT 5
```

TTL: 90 minutes (`METAR_TTL_SECONDS` in `shared/timing.py`), not operator-configurable.

## Configuration

See [Data Runners](https://github.com/BrentIO/SkyFollower/blob/main/runners/README.md#configuration) for the full list of environment variables every runner reads.

## MQTT

Published once, at the end of a run, to `SkyFollower/runner/us-noaa-awc-metar/statistic/{name}` (all retained):

| Topic suffix | Value | Format |
|---|---|---|
| `records_imported` | e.g. `5052` | Integer as string |
| `last_run_at` | e.g. `2026-12-12T18:52:01.123456+00:00` | ISO 8601 UTC |
| `last_run_status` | `Success` or `Failure` | String |
