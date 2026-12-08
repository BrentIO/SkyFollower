# New Zealand 🇳🇿 CAA Registry

> **This runner is disabled.** The NZ CAA register download is behind a
> human-verification challenge, so it cannot be fetched automatically. No
> image is published and nothing schedules it. Records it already imported
> expire after 14 days, after which `ZK-` aircraft have Mictronics data only.
> See [Removing its Home Assistant entities](#removing-its-home-assistant-entities).

| | |
|---|---|
| **Name** | `nz-caa-registry` |
| **Country** | New Zealand |
| **Registration prefix** | `ZK-` |
| **Data source** | https://www.aviation.govt.nz/assets/aircraft/aircraft-register/Aircraft-Register-for-website.csv |
| **Format** | CSV (fixed URL) |
| **Run frequency** | Not scheduled (disabled) |
| **Depends on Mictronics for ICAO hex** | No — the CSV publishes its own `Mode S Code HEX` column, so `icao_hex` is read directly from the source data. |

## How it works

The CSV is downloaded whole from a fixed URL and decoded as `utf-8-sig` (the file carries a BOM), then parsed with `csv.DictReader`. The genuinely tricky part is `Owner Address`: it's a single free-text field shaped like `"Street 1[, Street 2, ...], City PostalCode, Country"`. `_parse_address` splits on `", "`, treats the last segment as the country and the second-to-last as a combined "City PostalCode" pair (matched with a regex), and falls back to treating everything but the last segment as street lines when the city/postal pattern doesn't match or the candidate city looks like a PO box. Every written record explicitly sets `military: false` — this register is exclusively civil, and the explicit value ensures a stale `military: true` flag (from Mictronics or a prior record on a reused hex) is corrected on re-registration.

## Columns

| Source column | Imported | Notes |
|---|---|---|
| `Mode S Code HEX` | ✅ | ICAO hex; record is dropped entirely if blank |
| `Registration Mark` | ✅ | → `registration` |
| `Model Category` | ✅ | → `aircraft.type`, decoded via lookup table (e.g. `Aeroplane (Aircraft)` → `Airplane`) |
| `Manufacturer` | ✅ | → `aircraft.manufacturer` |
| `Model` | ✅ | → `aircraft.model` |
| `Serial No.` | ✅ | → `aircraft.serial_number` |
| `Owner Name` | ✅ | → `registrant.names[0]` |
| `Owner Address` | ✅ | Free-text parsed into `registrant.street[]` / `city` / `postal_code` / `country` |
| `Registered on` | ❌ | Present in source; not read by this runner |
| `MCTOW (Kg)` | ❌ | Present in source; not read by this runner |
| `Mode S Code Binary` | ❌ | Present in source; not read by this runner |
| `Flight manual no.` | ❌ | Present in source; not read by this runner |

See `specs/data-dictionary.yaml` (`nz-caa-registry` entry) for full column semantics and cross-source schema notes.

## Example Output

Read back the merged record for a given ICAO hex (combines this runner's data with Mictronics and any other sources that have written to the same key):

```bash
docker run --rm --network host redis:latest redis-cli EVAL "$(cat ./shared/lua/merge_aircraft.lua)" 0 C804C7 | python3 -m json.tool --sort-keys --no-ensure-ascii
```

```json
{
    "aircraft": {
        "manufacturer": "Cessna Aircraft Company",
        "manufacturer_model": "CESSNA 152",
        "model": "A152",
        "serial_number": "A1520919",
        "type": "Airplane",
        "type_designator": "C152"
    },
    "data_sources": [
        "mictronics",
        "nz-caa-registry"
    ],
    "icao_hex": "C804C7",
    "military": false,
    "registrant": {
        "city": "Wellington",
        "country": "NZ",
        "names": [
            "Roc On Aviation Limited"
        ],
        "postal_code": "6022",
        "street": [
            "15 Bowes Crescent",
            "Strathmore Park"
        ]
    },
    "registration": "ZK-NPH"
}
```

```bash
docker run --rm --network host redis:latest redis-cli EVAL "$(cat ./shared/lua/merge_aircraft.lua)" 0 C81E2C | python3 -m json.tool --sort-keys --no-ensure-ascii
```

```json
{
    "aircraft": {
        "manufacturer": "Airbus",
        "manufacturer_model": "AIRBUS A-320",
        "model": "A320-232",
        "serial_number": "4926",
        "type": "Airplane",
        "type_designator": "A320"
    },
    "data_sources": [
        "mictronics",
        "nz-caa-registry"
    ],
    "icao_hex": "C81E2C",
    "military": false,
    "registrant": {
        "city": "Auckland",
        "country": "NZ",
        "names": [
            "Air New Zealand Limited"
        ],
        "postal_code": "1142",
        "street": [
            "C/- Internal Address AKL 43/G",
            "Private Bag 92007",
            "Victoria Street West"
        ]
    },
    "registration": "ZK-OJS"
}
```

## Configuration

See [Data Runners](https://github.com/BrentIO/SkyFollower/blob/main/runners/README.md#configuration) for the full list of environment variables every runner reads. This runner writes `aircraft:registry:{icao_hex}` with a fixed 14-day TTL (`ENRICHMENT_TTL_SECONDS` in `shared/timing.py`).

## MQTT

Published once, at the end of a run, to `SkyFollower/runner/nz-caa-registry/statistic/{name}` (all retained):

| Topic suffix | Value | Format |
|---|---|---|
| `records_imported` | e.g. `271` | Integer as string |
| `last_run_at` | e.g. `2026-07-07T14:32:01.123456+00:00` | ISO 8601 UTC |
| `last_run_status` | `Success` or `Failure` | String |

Home Assistant autodiscovery configs are also published (retained) to `homeassistant/sensor/SkyFollower_runner_nz_caa_registry_{name}/config` for each of the three stats above.

## Removing its Home Assistant entities

The runner's retained MQTT messages stay on the broker. Clearing them removes
its sensors and, while `core-health` is running, its update entity. Add `-h`,
`-u` and `-P` as your broker requires:

```bash
for topic in \
  homeassistant/sensor/SkyFollower_runner_nz_caa_registry_{records_imported,last_run_at,last_run_status}/config \
  SkyFollower/runner/nz-caa-registry/statistic/{records_imported,last_run_at,last_run_status} \
  SkyFollower/register/SkyFollower_runner_nz_caa_registry{,/update}
do
  mosquitto_pub -t "$topic" -r -n
done
```
