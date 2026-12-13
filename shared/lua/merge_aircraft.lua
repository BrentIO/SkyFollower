-- merge_aircraft.lua
--
-- Merges aircraft:mictronics:{icao_hex}, aircraft:registry:{icao_hex}, and
-- aircraft:livery:{icao_hex} into a single JSON document and returns it as a
-- string.
--
-- ARGV[1] : icao_hex (e.g. "A8AE7F")
--
-- Returns nil if all three keys are absent for the given icao_hex AND the
-- hex does not resolve via the ICAO hex-range table either (see
-- apply_country_resolution below) -- otherwise, with all three keys
-- absent but a hex-range match, a minimal {icao_hex, country, country_code,
-- data_sources: ["icao-hex-range"]} record is returned instead of nil, so a
-- hex Mictronics/no registry/no livery has ever heard of but that still
-- falls in a known country's ICAO address block resolves to something
-- rather than "No aircraft data found".
-- Fields win in this priority order, lowest to highest: mictronics,
-- registry, livery (same semantics as the old deep-merge-on-write pattern,
-- but performed server-side at read time). In practice registry and livery
-- never write overlapping fields — livery only ever contributes
-- special_livery — but the ordering is preserved so the three-source
-- stacking (mictronics -> registry -> livery) holds even if that changes.
--
-- If the merged result has no aircraft.manufacturer_model (only ever written by
-- mictronics), it is synthesized from aircraft.manufacturer / aircraft.model —
-- whichever civil registry runner supplied them — so TTS still has something to
-- announce for hexes Mictronics hasn't picked up. This is computed on the
-- merged result only, never written back to either Redis key, so it self-heals
-- the moment Mictronics later picks up the hex and can never shadow or degrade
-- a real Mictronics value.
--
-- country/country_code (country of registration) are resolved here too, also
-- never written back:
--   1. If a country registry runner already wrote country_code onto
--      aircraft:registry, that value wins outright (it is exact; the runner
--      IS that country's own CAA).
--   2. Otherwise, icao_hex is matched against lookup:icao-code-blocks (VRS's
--      code-blocks.csv, imported by the vrs-standing-data runner) — a table
--      of ICAO 24-bit address allocation ranges, each row keyed by a
--      (bitmask, significant_bitmask) pair. Checked in the table's own
--      stored order (pre-sorted descending by significant_bitmask), taking
--      the first row where (icao_hex AND significant_bitmask) == bitmask —
--      the standard VRS-style longest-prefix-bitmask match. The
--      table's CountryISO2 "ZZ" catch-all rows (the two entries that between
--      them cover the whole address space) are dropped at import time, so
--      "no row matches" is the genuine, expected outcome for an
--      unallocated/reserved hex, not a bug.
--   3. Either way, once a country_code is in hand, lookup:icao-countries
--      (VRS's countries.csv, same runner) resolves it to an English name —
--      one shared table for both registry-sourced and hex-range-matched
--      codes, so a country's display name is never duplicated per-runner.
--
-- Each of the three keys carries its own scalar `source` field naming the
-- runner that wrote it (e.g. "mictronics", "us-faa-registry"). A plain deep_merge
-- would let later keys silently clobber earlier ones, hiding the fact that
-- an aircraft's enrichment came from more than one runner. Instead the
-- result never carries a bare `source` — every present key's `source` is
-- collected into `data_sources`, an array in mictronics -> registry ->
-- livery order, distinct from the unrelated per-flight
-- `receiver_sources` field (1090/978/EXTERNAL).
--
-- Called by the message processor via EVALSHA so the merge is a single round-trip.

local icao_hex = ARGV[1]

local function deep_merge(base, update)
    for k, v in pairs(update) do
        if type(v) == 'table' and type(base[k]) == 'table' then
            deep_merge(base[k], v)
        else
            base[k] = v
        end
    end
end

local function is_absent(v)
    return v == nil or v == cjson.null
end

local function trim(s)
    return (s:gsub('^%s+', ''):gsub('%s+$', ''))
end

local function apply_manufacturer_model_fallback(result)
    if result.aircraft and is_absent(result.aircraft.manufacturer_model) then
        local parts = {}
        for _, field in ipairs({'manufacturer', 'model'}) do
            local v = result.aircraft[field]
            if not is_absent(v) then
                local trimmed = trim(v)
                if trimmed ~= '' then
                    table.insert(parts, trimmed)
                end
            end
        end
        if #parts > 0 then
            result.aircraft.manufacturer_model = table.concat(parts, ' ')
        end
    end
end

local TYPE_IDENTITY_FIELDS = {
    'type', 'manufacturer_model', 'type_designator', 'description_code', 'manufacturer', 'model',
}

-- A registry only carries a type_designator it deduced by consensus, so a differing one means the registry wins.
local function drop_conflicting_mictronics_type(mictronics_doc, registry_doc)
    if not (mictronics_doc and registry_doc and mictronics_doc.aircraft and registry_doc.aircraft) then
        return
    end
    local registry_designator = registry_doc.aircraft.type_designator
    local mictronics_designator = mictronics_doc.aircraft.type_designator
    if is_absent(registry_designator) or is_absent(mictronics_designator)
        or registry_designator == mictronics_designator then
        return
    end
    for _, field in ipairs(TYPE_IDENTITY_FIELDS) do
        mictronics_doc.aircraft[field] = nil
    end
end

local function resolve_hex_range_country_code(icao_hex)
    -- lookup:icao-code-blocks is a single JSON array covering all
    -- (non-catch-all) VRS code-blocks rows, pre-sorted descending by
    -- significant_bitmask. One JSON.GET, then a linear scan taking the
    -- first bitwise match -- sub-millisecond at this size (~811 rows).
    local raw = redis.call('JSON.GET', 'lookup:icao-code-blocks')
    if not raw then
        return nil
    end
    local icao_int = tonumber(icao_hex, 16)
    if icao_int == nil then
        return nil
    end
    local blocks = cjson.decode(raw)
    for _, block in ipairs(blocks) do
        if bit.band(icao_int, block.significant_bitmask) == block.bitmask then
            return block.country_code
        end
    end
    return nil
end

local function resolve_country_name(country_code)
    local raw = redis.call('JSON.GET', 'lookup:icao-countries')
    if not raw then
        return nil
    end
    local countries = cjson.decode(raw)
    local name = countries[country_code]
    if is_absent(name) then
        return nil
    end
    return name
end

local function apply_country_resolution(result, icao_hex)
    if is_absent(result.country_code) then
        local resolved = resolve_hex_range_country_code(icao_hex)
        if resolved ~= nil then
            result.country_code = resolved
        end
    end
    if not is_absent(result.country_code) and is_absent(result.country) then
        local name = resolve_country_name(result.country_code)
        if name ~= nil then
            result.country = name
        end
    end
end

local function collect_data_sources(mictronics_doc, registry_doc, livery_doc)
    -- Three explicit checks rather than ipairs() over a {a, b, c} table:
    -- ipairs stops at the first nil element, so if mictronics_doc were nil
    -- (Mictronics hasn't picked up this hex yet) it would silently skip
    -- registry_doc/livery_doc too, even though they're present.
    --
    -- Must run BEFORE deep_merge: `result` below starts out as the *same
    -- table* as mictronics_doc (not a copy), so deep_merge(result,
    -- registry_doc) mutates mictronics_doc.source in place. Reading .source
    -- off all three docs here, before any merging happens, is what keeps
    -- them from aliasing into the same value.
    local data_sources = {}
    if mictronics_doc and not is_absent(mictronics_doc.source) then
        table.insert(data_sources, mictronics_doc.source)
    end
    if registry_doc and not is_absent(registry_doc.source) then
        table.insert(data_sources, registry_doc.source)
    end
    if livery_doc and not is_absent(livery_doc.source) then
        table.insert(data_sources, livery_doc.source)
    end
    return data_sources
end

local mictronics_raw = redis.call('JSON.GET', 'aircraft:mictronics:' .. icao_hex)
local registry_raw   = redis.call('JSON.GET', 'aircraft:registry:'   .. icao_hex)
local livery_raw     = redis.call('JSON.GET', 'aircraft:livery:'     .. icao_hex)

if not mictronics_raw and not registry_raw and not livery_raw then
    -- Nothing from any of the three sources -- the hex-range table is the
    -- only thing left that could still know anything about this hex.
    local hex_range_only = {icao_hex = icao_hex}
    apply_country_resolution(hex_range_only, icao_hex)
    if is_absent(hex_range_only.country_code) then
        return nil
    end
    hex_range_only.data_sources = {'icao-hex-range'}
    return cjson.encode(hex_range_only)
end

local mictronics_doc = mictronics_raw and cjson.decode(mictronics_raw) or nil
local registry_doc   = registry_raw   and cjson.decode(registry_raw)   or nil
local livery_doc     = livery_raw     and cjson.decode(livery_raw)     or nil

local data_sources = collect_data_sources(mictronics_doc, registry_doc, livery_doc)

drop_conflicting_mictronics_type(mictronics_doc, registry_doc)

local result = mictronics_doc or {}
if registry_doc then
    deep_merge(result, registry_doc)
end
if livery_doc then
    deep_merge(result, livery_doc)
end

result.source = nil
if #data_sources > 0 then
    result.data_sources = data_sources
end

apply_manufacturer_model_fallback(result)

-- The mictronics/country-registry runners write type/category/manufacturer/
-- model/seats/powerplant/serial_number/manufactured_date nested one level
-- deeper, under their own result.aircraft sub-object -- icao_hex/
-- registration/military/registrant stay top-level. AircraftRecord's shape
-- is flat (matching the legacy AROI /registration/icao_hex/{hex} response),
-- so promote the nested keys to the top level here, the single choke point
-- both real consumers (message-processor, management-ui) go through, rather
-- than leaving it to each caller. A key already present at the top level
-- (there aren't any today, but a future runner change shouldn't silently
-- reorder precedence) is never overwritten by the nested copy.
if type(result.aircraft) == 'table' then
    for k, v in pairs(result.aircraft) do
        if result[k] == nil then
            result[k] = v
        end
    end
    result.aircraft = nil
end

apply_country_resolution(result, icao_hex)

return cjson.encode(result)
