"""
Tests for message-processor/main.py components that don't require live
infrastructure.
"""

from __future__ import annotations

import importlib.util
import json
import logging
import math
import os
import pathlib
import signal
import sqlite3
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pika
import pyModeS as pms
import pytest
import redis
from pyModeS._altcode import altcode_to_altitude
from pyModeS._bits import crc_remainder
from pyModeS.position._cpr import cprNL

# message-processor/ can't be imported as a normal package (hyphen isn't a
# valid identifier), so register it under 'message_processor' via importlib,
# same workaround archive-processor/tests/conftest.py uses. Lives inline
# here, not in a conftest.py, since pytest derives plugin names from
# "tests/conftest.py" and a second same-named one collides with
# archive-processor's at collection time.
_HERE = os.path.dirname(os.path.abspath(__file__))
_MESSAGE_PROCESSOR_DIR = os.path.dirname(_HERE)
_REPO_ROOT = os.path.dirname(_MESSAGE_PROCESSOR_DIR)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

if "message_processor" not in sys.modules:
    _spec = importlib.util.spec_from_file_location(
        "message_processor",
        os.path.join(_MESSAGE_PROCESSOR_DIR, "__init__.py"),
        submodule_search_locations=[_MESSAGE_PROCESSOR_DIR],
    )
    _pkg = importlib.util.module_from_spec(_spec)
    _pkg.__path__ = [_MESSAGE_PROCESSOR_DIR]
    _pkg.__package__ = "message_processor"
    sys.modules["message_processor"] = _pkg
    _spec.loader.exec_module(_pkg)

from message_processor.main import (  # noqa: E402  (after sys.path/package setup)
    Flight,
    MessageProcessor,
    _CounterAccumulator,
    _KeyedCounterAccumulator,
    _MapUdpPublisher,
    _RateTracker,
    _TimeTracker,
    _DB_SNAPSHOT_INTERVAL_SECONDS,
    _SCHEMA,
    _flight_metadata_snapshot,
    _migrate_schema,
    _confirm_after_repeated_sightings,
    _PARITY_ERROR_CONFIRM_COUNT,
    IDENT_CONFIRM_COUNT,
    IDENT_CONFIRM_WINDOW_SECONDS,
    PARITY_ERROR_CONFIRM_WINDOW_SECONDS,
    main as processor_main,
)
from shared.fallback_queue import DEFAULT_DEAD_LETTER_MAX_BYTES  # noqa: E402
from shared.models import InboundMessage, Position, RawFrame, Velocity
from shared.rabbitmq_topology import (  # noqa: E402
    ADSB_EXCHANGE,
    ADSB_UNROUTABLE_EXCHANGE,
    ARCHIVE_QUEUE_NAME,
    RAW_FRAMES_QUEUE_NAME,
)
from shared.redis_keys import (
    message_processor_heartbeat_key,
    metrics_operator_misses_key,
    metrics_registration_misses_key,
    metrics_total_messages_processed_key,
    operator_key,
    rule_trigger_day_key,
    rule_trigger_lifetime_key,
)
from shared.timing import (  # noqa: E402
    MAP_HEARTBEAT_INTERVAL_SECONDS,
    MAP_METADATA_RESEND_INTERVAL_SECONDS,
    MAX_MESSAGE_LAG_SECONDS,
    RULE_TRIGGER_DAY_TTL_SECONDS,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_db() -> sqlite3.Connection:
    db = sqlite3.connect(":memory:", check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.executescript(_SCHEMA)
    return db


def _make_migrated_db() -> sqlite3.Connection:
    """Like _make_db(), but also runs _migrate_schema() -- needed for
    anything exercising the positions/velocities unique index, which is
    created there rather than in _SCHEMA (see _migrate_schema's docstring)."""
    db = _make_db()
    _migrate_schema(db)
    return db


def _minimal_config() -> dict:
    return {
        "redis": {"host": "localhost"},
        "rabbitmq": {"host": "localhost", "username": "u", "password": "p"},
    }


def _make_processor(
    cfg: dict | None = None,
    message_processor_id: str = "0",
    data_dir: str | None = None,
) -> tuple[MessageProcessor, MagicMock]:
    """Construct a real MessageProcessor with Redis/rules/processor-ID-claim
    mocked out, matching TestProcessorEnrichment's pattern but keeping the
    real snapshot-backed active store -- needed for the crash-recovery and
    message-clock tests below."""
    cfg = cfg or _minimal_config()
    with patch("message_processor.main.DATA_DIR", data_dir or tempfile.mkdtemp()), \
         patch("message_processor.main.redis_lib.Redis") as MockRedis, \
         patch("message_processor.main.RulesEngine"), \
         patch("message_processor.main.pathlib.Path"), \
         patch.object(MessageProcessor, "_claim_message_processor_id"):
        mock_redis = MagicMock()
        mock_redis.script_load.return_value = "abc123sha"
        # Default RedisJSON reads to "no data" -- an unconfigured MagicMock
        # is truthy and not JSON-serializable, which breaks flight.save() if
        # a test incidentally triggers operator enrichment.
        mock_redis.json.return_value.get.return_value = None
        MockRedis.return_value = mock_redis
        p = MessageProcessor(cfg, message_processor_id=message_processor_id)
        p._redis = mock_redis
        p._merge_sha = "abc123sha"
        p._route_sha = "routesha123"
        p._rules_engine.evaluate.return_value = []
        return p, mock_redis


# ---------------------------------------------------------------------------
# Synthetic DF17 BDS 0,5 (airborne position) frame builder.
#
# PipeDecoder's CPR pairing/bootstrap logic needs a real track (several
# timestamped messages), not a single hand-built dict. Since pyModeS has no
# encode-side API, this builds real valid-CRC DF17 frames from scratch: a
# CPR encoder, a brute-force search over the 12-bit AC altitude field, and
# crc_remainder for the PI field. Verified against pms.decode() in
# test_synthetic_airborne_frame_round_trips_through_real_pms_decode below.
# Used for the "clean track" context around real captured bad frames in
# TestPipeDecoderRegressionFixtures.
# ---------------------------------------------------------------------------

_AC12_FOR_ALTITUDE_CACHE: dict[int, int] = {}


def _ac12_for_altitude(alt_ft: int) -> int:
    """Brute-force the 12-bit BDS 0,5 AC field that decodes to alt_ft.

    Inverts pyModeS.decoder.bds.bds05.decode_bds05's altcode assembly
    (12-bit AC -> 13-bit Gillham/linear altcode -> altcode_to_altitude()).
    Only Q=1 (25ft linear) codes are considered -- adequate for any
    round-number test altitude.
    """
    if alt_ft in _AC12_FOR_ALTITUDE_CACHE:
        return _AC12_FOR_ALTITUDE_CACHE[alt_ft]
    for ac12 in range(4096):
        altcode = ((ac12 >> 6) << 7) | (ac12 & 0x3F)
        if altcode_to_altitude(altcode) == alt_ft:
            _AC12_FOR_ALTITUDE_CACHE[alt_ft] = ac12
            return ac12
    raise ValueError(f"no 12-bit AC field decodes to {alt_ft} ft")


def _cpr_encode_airborne(lat: float, lon: float, fflag: int) -> tuple[int, int]:
    """Encode (lat, lon) as 17-bit airborne CPR (lat_cpr, lon_cpr).

    Standard DO-260B CPR encoding, using pyModeS's own cprNL() for the
    longitude zone count so this always agrees with how pyModeS's decode
    side will later interpret these same bits.
    """
    nb = 17
    dlat = 360.0 / 60.0 if fflag == 0 else 360.0 / 59.0
    yz = math.floor(2**nb * ((lat % dlat) / dlat) + 0.5) % (2**nb)
    rlat = dlat * (yz / 2**nb + math.floor(lat / dlat))
    nl = cprNL(rlat)
    n = max(nl - fflag, 1)
    dlon = 360.0 / n
    xz = math.floor(2**nb * ((lon % dlon) / dlon) + 0.5) % (2**nb)
    return yz, xz


def _build_df17_airborne_position(
    icao_hex: str, alt_ft: int, fflag: int, lat: float, lon: float, *, tc: int = 11,
) -> str:
    """Build a real, valid-CRC DF17 BDS 0,5 (airborne position) hex frame."""
    icao = int(icao_hex, 16)
    ac = _ac12_for_altitude(alt_ft)
    cpr_lat, cpr_lon = _cpr_encode_airborne(lat, lon, fflag)

    payload = 0
    payload |= (tc & 0x1F) << 51
    payload |= (0 & 0x3) << 49  # surveillance status
    payload |= (0 & 0x1) << 48  # nic_b
    payload |= (ac & 0xFFF) << 36
    payload |= (0 & 0x1) << 35  # time-sync bit
    payload |= (fflag & 0x1) << 34
    payload |= (cpr_lat & 0x1FFFF) << 17
    payload |= (cpr_lon & 0x1FFFF)

    df, ca = 17, 5
    first_88_bits = (df << 27 | ca << 24 | icao) << 56 | payload
    pi = crc_remainder(first_88_bits << 24, 112)
    return format((first_88_bits << 24) | pi, "028X")


def test_synthetic_airborne_frame_round_trips_through_real_pms_decode():
    """Independent verification (see module comment above) that
    _build_df17_airborne_position produces a real, CRC-valid frame whose
    fields pms.decode() reads back exactly as requested."""
    raw = _build_df17_airborne_position("A4493F", 34000, fflag=1, lat=28.80629, lon=-80.95075)
    r = pms.decode(raw)
    assert r["crc_valid"] is True
    assert r["icao"] == "A4493F"
    assert r["bds"] == "0,5"
    assert r["altitude"] == 34000
    assert r["cpr_format"] == 1


# ---------------------------------------------------------------------------
# _decode_1090 (pyModeS 3.x migration)
#
# Hex frames are hand-crafted with pyModeS's own CRC function, each built to
# exercise exactly one field combination and verified against pms.decode()
# directly. This is the coverage that would have caught a pyModeS 3.x
# migration bug (pms.df() raising on every message) -- every other test in
# this file calls _update_flight directly with hand-built dicts and never
# touches real decode.
# ---------------------------------------------------------------------------

class TestDecode1090:
    def test_ident_and_wake_turbulence_category(self):
        # TC=4, category=5 (Heavy), callsign "TESTHVY1"
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F255054D42166710A1432",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["ident"] == "TESTHVY1"
        assert data["wake_turbulence_category"] == "heavy"

    def test_gps_velocity(self):
        # TC=19 subtype 1 (GPS): groundspeed=159, track≈182.8804 raw from
        # pyModeS, rounded to 1 decimal place by _decode_1090.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8D485020994409940838175B284F",
            icao_hex="485020", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["velocity"] == 159
        assert data["heading"] == 182.9
        assert data["vertical_speed"] == -832

    def test_airspeed_velocity(self):
        # TC=19 subtype 3 (airspeed): airspeed=250 IAS, heading=90.0
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F9B05001F600000533884",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["velocity"] == 250
        assert data["heading"] == 90.0

    def test_configured_reference_no_longer_influences_position(self):
        # PipeDecoder never consults the receiver's configured lat/lon for
        # airborne CPR -- unlike the old pms.decode(reference=...) call, it
        # has zero effect on a single position message.
        p, _ = _make_processor(_minimal_config() | {"latitude": 52.2572, "longitude": 3.9198})
        msg = InboundMessage(
            raw="8D40621D58C382D690C8AC2863A7",
            icao_hex="40621D", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert "latitude" not in data
        assert "longitude" not in data
        assert data["altitude"] == 38000

    def test_position_without_configured_reference(self):
        # No latitude/longitude in config — altitude still decodes, but
        # position can't be resolved from a single message without a CPR
        # pair or an established bootstrap/local reference (#1841).
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8D40621D58C382D690C8AC2863A7",
            icao_hex="40621D", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert "latitude" not in data
        assert data["altitude"] == 38000

    def test_squawk_decoded_from_df21(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="A800030F992252CD453820AD87FB",
            icao_hex="71BE3A", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["squawk"] == "2646"

    def test_crc_valid_is_none_and_a_no_op_for_df21(self):
        """Documents real pyModeS behavior (verified empirically): crc_valid
        is None for DF5/20/21 — pyModeS can't compute a real crc_valid for
        these DF types without an ICAO hint we don't supply, so it reports
        None rather than True or False. That still means there's no
        single-message corruption signal to check a squawk against here
        (None is neither True nor False), so decoding is a no-op either
        way — see _decode_1090's own comments for how crc_valid is treated
        downstream."""
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="A800030F992252CD453820AD87FB",
            icao_hex="000000", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["squawk"] == "2646"

    def test_adsb_version(self):
        # TC=31 subtype 0, version=2
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7FF8000000004000F9567C",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["adsb_version"] == 2

    def test_emitter_category(self):
        # Same TC=4, category=5 frame as test_ident_and_wake_turbulence_category:
        # identification set A (TC=4), subcategory 5 -> "A5".
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F255054D42166710A1432",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["emitter_category"] == "A5"

    def test_emitter_category_absent_for_subcategory_zero(self):
        # A category-0 identification message ("no category information")
        # yields no emitter_category, same as its wake_vortex being unset.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F255054D42166710A1432",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "df": 17, "crc_valid": True, "typecode": 1, "category": 0,
            "callsign": "TEST1",
        }):
            data = p._decode_1090(msg)
        assert "emitter_category" not in data

    def test_corrupted_crc_rejected(self):
        # Same position message as above with the last hex char flipped —
        # pyModeS still returns the (now-untrustworthy) decoded fields with
        # crc_valid=False; the message must still be rejected.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8D40621D58C382D690C8AC2863A0",
            icao_hex="40621D", received_at=1.0, source="1090",
        )
        assert p._decode_1090(msg) is None

    def test_message_type_with_no_tracked_fields_dropped(self):
        # TC=28 (ACAS RA broadcast) — no df/typecode filtering exists
        # anymore, so this relies purely on the message not populating any
        # field _decode_1090 extracts.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7FE00000000000005E3ED8",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        assert p._decode_1090(msg) is None

    def test_garbage_input_dropped(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="not-valid-hex", icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        assert p._decode_1090(msg) is None

    def test_too_short_input_dropped(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8D4B19", icao_hex="4B1900", received_at=1.0, source="1090",
        )
        assert p._decode_1090(msg) is None

    # DF5/DF21 report crc_valid=None (pyModeS can't verify them without an
    # ICAO hint), which the `is False` check above lets through. These are
    # 19 real captured "parity error" messages; several produce fabricated
    # reserved/emergency squawks from corrupted bits. _decode_1090 still
    # surfaces the value -- trusting it is _update_flight's job (see
    # TestSquawkConfirmation/TestIdentConfirmation).
    @pytest.mark.parametrize("raw,expected_squawk", [
        ("A8AE2ACA7DB5CA4AC22FCE4A0F04", "7600"),
        ("2CFB4A8ABA3544", "7600"),
        ("2D374A8AA103FF", "7600"),
        ("2E3FFFFF34D379", "7777"),
        ("AEE18AAAF390D1B076038A62D1A2", "7700"),
        ("2A000A8ABF824C", "7600"),
        ("AA000A8A0009F9327E6FC482913F", "7600"),
        ("AA000A8A00179B3C4004E841CAF5", "7600"),
        ("AA000A8A0009F7323E77D48A5561", "7600"),
        ("AA000A8A0009F731FE9FCE5D92FB", "7600"),
        ("AA000A8A203B3C0712082019F93B", "7600"),
        ("AA000A8A00179F3C0004E738B9D7", "7600"),
        ("AA000A8A0009F9323E4FD036F58A", "7600"),
        ("A9B16AE2248F41F8F8A505674BD4", "7500"),
        ("2FC26A8AE10854", "7600"),
        ("287A8ACA7DD46A", "7600"),
        ("AA3AEAAAE875E55C985DAB8B392E", "7700"),
        ("AC9B2AAA61141677E2DBD5ED6DFF", "7700"),
        ("2F3FFFFF73537B", "7777"),
    ])
    def test_captured_parity_error_messages_dont_crash(self, raw, expected_squawk):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw=raw, icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data is not None
        assert data["squawk"] == expected_squawk
        # None of these 19 are DF17/18 -- pyModeS can't verify them, so
        # _update_flight must not trust this squawk on a single message.
        assert data["verified"] is False

    def test_verified_squawk_from_df17_aircraft_status_broadcast(self):
        # DF17 TC=28 subtype 1 ("Aircraft status") re-encodes the same
        # squawk in a real extended-squitter message with genuine CRC
        # (unlike DF5/21's ICAO-derived kind) -- hand-crafted and verified
        # against pms.decode() directly.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7FE12AAA0000000060E34A",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["squawk"] == "7700"
        assert data["verified"] is True

    def test_verified_ident_from_extended_squitter(self):
        # DF17 TC=4 ident broadcast -- real CRC, unlike DF20/21's BDS 2,0
        # Comm-B register. Same message as
        # test_ident_and_wake_turbulence_category above.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F255054D42166710A1432",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["ident"] == "TESTHVY1"
        assert data["verified"] is True

    def test_unverified_ident_from_comm_b_bds20(self):
        # DF21 Comm-B BDS 2,0 -- one of the 19 captured parity-error
        # messages, which decodes both a fabricated squawk *and* a
        # fabricated callsign ("N30GD") from the same corrupted, CRC-
        # unverifiable message.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="AA000A8A203B3C0712082019F93B",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        data = p._decode_1090(msg)
        assert data["ident"] == "N30GD"
        assert data["verified"] is False

    # Plausibility filtering (#1565): crafting a real hex frame with an
    # out-of-range lat/lon/altitude isn't practical, so these patch
    # pms.decode() directly with hand-built result dicts instead.
    def test_verified_altitude_out_of_range_dropped_but_squawk_survives(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F00000000000000000000",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": True,
            "squawk": "1200",
            "altitude": 70000,
        }):
            data = p._decode_1090(msg)
        assert data["squawk"] == "1200"
        assert data["verified"] is True
        assert "altitude" not in data

    def test_verified_latitude_out_of_range_dropped(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F00000000000000000000",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": True,
            "latitude": 95.0,
            "longitude": 10.0,
        }):
            data = p._decode_1090(msg)
        assert data is None

    def test_verified_longitude_out_of_range_dropped(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F00000000000000000000",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": True,
            "latitude": 10.0,
            "longitude": 200.0,
        }):
            data = p._decode_1090(msg)
        assert data is None

    def test_unverified_df5_20_21_never_contributes_position_or_altitude(self):
        # crc_valid=None (DF5/20/21): an in-range but fabricated position
        # must still be dropped -- only crc_valid=True may supply
        # latitude/longitude/altitude. squawk is unaffected.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="A800030F992252CD453820AD87FB",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": None,
            "squawk": "1200",
            "latitude": 40.0,
            "longitude": -74.0,
            "altitude": 10000,
        }):
            data = p._decode_1090(msg)
        assert data["squawk"] == "1200"
        assert data["verified"] is False
        assert "latitude" not in data
        assert "longitude" not in data
        assert "altitude" not in data

    def test_verified_valid_position_and_altitude_pass_through_unchanged(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F00000000000000000000",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": True,
            "latitude": 40.64,
            "longitude": -73.78,
            "altitude": 38000,
        }):
            data = p._decode_1090(msg)
        assert data["latitude"] == 40.64
        assert data["longitude"] == -73.78
        assert data["altitude"] == 38000

    def test_verified_position_rounded_to_five_decimal_places(self):
        # Same precision cap as Position._cap_coordinate_precision, applied
        # here at decode time rather than only at archive-construction time
        # -- so the map feed and rules engine see the same rounded value
        # the archive path does.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F00000000000000000000",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": True,
            "latitude": 28.754805225436968,
            "longitude": -81.30412345678901,
        }):
            data = p._decode_1090(msg)
        assert data["latitude"] == 28.75481
        assert data["longitude"] == -81.30412

    def test_heading_rounded_to_one_decimal_place(self):
        # Same precision cap as Velocity._cap_heading_precision.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7F00000000000000000000",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        with patch.object(p._pipe_decoder, "decode", return_value={
            "crc_valid": True,
            "track": 85.69553103949202,
        }):
            data = p._decode_1090(msg)
        assert data["heading"] == 85.7


# ---------------------------------------------------------------------------
# _decode_978 (pyModeS978 UAT decoding)
#
# UAT frames are hand-crafted with a synthetic frame builder ported from
# pyModeS978's own test suite (test-only there, not shipped in the PyPI
# package), verified against pyModeS978.decode() directly before being
# hardcoded here -- same discipline TestDecode1090 uses for 1090 frames.
# ---------------------------------------------------------------------------

class TestDecode978:
    def test_ident_and_wake_turbulence_category(self):
        # payload_type=1 (long), category=4 (medium/large high vortex),
        # callsign "TEST978A"
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E335818151F32A59C9019432C0E01D96B3912D0A0800000210000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["ident"] == "TEST978A"
        assert data["wake_turbulence_category"] == "medium"

    def test_airborne_position_and_velocity(self):
        # Same frame as above: lat/lon/altitude + airborne groundspeed/track/vertical_rate
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E335818151F32A59C9019432C0E01D96B3912D0A0800000210000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["latitude"] == pytest.approx(37.6213, abs=0.001)
        assert data["longitude"] == pytest.approx(-122.3790, abs=0.001)
        assert data["altitude"] == 34875
        assert data["velocity"] == 141
        assert data["heading"] == 45.0
        assert data["vertical_speed"] == 832
        assert data["adsb_version"] == 2

    def test_squawk_decoded(self):
        # Same raw bits as callsign, CSID bit selects squawk instead — no
        # callsign, no category (NO_INFORMATION, not populated)
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E300000000000000000000000000002A0024E6C40000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["squawk"] == "1200"
        assert "ident" not in data
        assert "wake_turbulence_category" not in data

    def test_no_information_category_not_populated(self):
        # callsign present, category=0 (NO_INFORMATION) — mirrors
        # _decode_1090's "No category information" guard
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000000000000003B04CAD40610000000200000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["ident"] == "NOCATAC1"
        assert "wake_turbulence_category" not in data
        assert "emitter_category" not in data

    def test_emitter_category(self):
        # Same frame as test_ident_and_wake_turbulence_category: UAT
        # category 4 -> set A ("ABCD"[4 // 8]), subcategory 4 -> "A4".
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E335818151F32A59C9019432C0E01D96B3912D0A0800000210000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["emitter_category"] == "A4"

    def test_emitter_category_set_b_without_wake_turbulence(self):
        # Same frame as test_ground_heading: UAT category 9 (glider) -> set
        # B, subcategory 1 -> "B1". A glider is not one of the mapped
        # wake-turbulence categories, so the emitter category is populated
        # even though wake_turbulence_category is not.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E300000000000000008042C000003AD755D6B3890000000200000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["emitter_category"] == "B1"
        assert "wake_turbulence_category" not in data

    def test_ground_heading(self):
        # On-ground frame, type code selects heading (not track); category=9
        # (glider/sailplane) -- not one of the 7 DO-260B wake-turbulence
        # categories, so it's left unset rather than mapped to anything.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E300000000000000008042C000003AD755D6B3890000000200000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["velocity"] == 15
        assert data["heading"] == 270.0
        assert "wake_turbulence_category" not in data

    def test_ground_track(self):
        # On-ground frame, type code selects track (not heading)
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000805540000005C4E6C4E6C40000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        data = p._decode_978(msg)
        assert data["velocity"] == 20
        assert data["heading"] == 90.0

    def test_uplink_frame_returns_none(self):
        # FIS-B uplink frame (432-byte payload, '+' direction) carries no
        # traffic data — decode() returns None, not an error.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="+" + "00" * 432,
            icao_hex="000000", received_at=1.0, source="978",
        )
        assert p._decode_978(msg) is None

    def test_malformed_input_dropped(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-ZZZZZZ", icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        assert p._decode_978(msg) is None

    def test_no_useful_fields_dropped(self):
        # payload_type=0 (short) — no Mode Status block present, so no
        # ident/squawk/category/version; every state-vector field left at
        # its "unavailable" raw value.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-00A3D3E30000000000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        assert p._decode_978(msg) is None

    # Plausibility filtering (#1565): same rationale as TestDecode1090's
    # equivalent tests above -- patch pyModeS978.decode() directly rather
    # than crafting a real UAT frame with an out-of-range position/altitude.
    def test_altitude_out_of_range_dropped_but_squawk_survives(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        with patch("message_processor.main.pyModeS978.decode", return_value={
            "squawk": "1200",
            "altitude": 70000,
        }):
            data = p._decode_978(msg)
        assert data["squawk"] == "1200"
        assert "altitude" not in data

    def test_latitude_out_of_range_dropped(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        with patch("message_processor.main.pyModeS978.decode", return_value={
            "latitude": 95.0,
            "longitude": 10.0,
        }):
            data = p._decode_978(msg)
        assert data is None

    def test_valid_position_and_altitude_pass_through_unchanged(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        with patch("message_processor.main.pyModeS978.decode", return_value={
            "latitude": 37.6213,
            "longitude": -122.3790,
            "altitude": 34875,
        }):
            data = p._decode_978(msg)
        assert data["latitude"] == 37.6213
        assert data["longitude"] == -122.3790
        assert data["altitude"] == 34875

    def test_position_rounded_to_five_decimal_places(self):
        # Same precision cap as Position._cap_coordinate_precision, applied
        # here at decode time rather than only at archive-construction time
        # -- so the map feed and rules engine see the same rounded value
        # the archive path does.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        with patch("message_processor.main.pyModeS978.decode", return_value={
            "latitude": 28.754805225436968,
            "longitude": -81.30412345678901,
        }):
            data = p._decode_978(msg)
        assert data["latitude"] == 28.75481
        assert data["longitude"] == -81.30412

    def test_heading_rounded_to_one_decimal_place(self):
        # Same precision cap as Velocity._cap_heading_precision.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E30000000000000000000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        with patch("message_processor.main.pyModeS978.decode", return_value={
            "track": 85.69553103949202,
        }):
            data = p._decode_978(msg)
        assert data["heading"] == 85.7


class TestDecodeMessageRouting:
    def test_978_source_routes_to_decode_978(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="-08A3D3E335818151F32A59C9019432C0E01D96B3912D0A0800000210000000000000",
            icao_hex="A3D3E3", received_at=1.0, source="978",
        )
        assert p._decode_message(msg)["ident"] == "TEST978A"

    def test_1090_source_routes_to_decode_1090(self):
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7FF8000000004000F9567C",
            icao_hex="A8AE7F", received_at=1.0, source="1090",
        )
        assert p._decode_message(msg)["adsb_version"] == 2

    def test_external_source_routes_to_decode_1090(self):
        # EXTERNAL-tagged frames are still raw Mode-S hex — same path as
        # 1090, source was never branched on before this PR either.
        p, _ = _make_processor()
        msg = InboundMessage(
            raw="8DA8AE7FF8000000004000F9567C",
            icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL",
        )
        assert p._decode_message(msg)["adsb_version"] == 2


# ---------------------------------------------------------------------------
# Flight SQLite operations
# ---------------------------------------------------------------------------

class TestFlight:
    def test_load_returns_false_for_unknown(self):
        db = _make_db()
        f = Flight(db)
        assert f.load("AAAAAA") is False

    def test_save_and_reload(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 2000.0
        f.total_messages = 42
        f.aircraft = {"icao_hex": "A8AE7F", "registration": "N659DL"}
        f.ident = "DAL659"
        f.registrant = {"names": ["Delta Air Lines Inc"]}
        f.receiver_sources = ["1090"]
        f.save()

        f2 = Flight(db)
        assert f2.load("A8AE7F") is True
        assert f2.ident == "DAL659"
        assert f2.total_messages == 42
        assert f2.aircraft["registration"] == "N659DL"
        assert f2.registrant == {"names": ["Delta Air Lines Inc"]}

    def test_receiver_sources_and_force_archive_round_trip(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 2000.0
        f.total_messages = 3
        f.receiver_sources = ["EXTERNAL", "1090"]
        f.force_archive = True
        f.save()

        f2 = Flight(db)
        assert f2.load("A8AE7F") is True
        assert f2.receiver_sources == ["EXTERNAL", "1090"]
        assert f2.force_archive is True

    def test_receiver_sources_and_force_archive_defaults(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 1000.0
        f.total_messages = 1
        f.save()

        f2 = Flight(db)
        f2.load("A8AE7F")
        assert f2.receiver_sources == []
        assert f2.force_archive is False

    def test_add_position(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 1000.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_position(Position(timestamp=1000.0, latitude=40.0, longitude=-73.0, altitude=5000))

        f2 = Flight(db)
        f2.load("A8AE7F")
        assert len(f2.positions) == 1
        assert f2.positions[0].altitude == 5000

    def test_add_velocity(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "BBBBBB"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_velocity(Velocity(timestamp=1.0, velocity=450.0, heading=270.0, vertical_speed=500))

        f2 = Flight(db)
        f2.load("BBBBBB")
        assert len(f2.velocities) == 1
        assert f2.velocities[0].velocity == 450.0

    def test_delete_removes_all_rows(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "CCCCCC"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_position(Position(timestamp=1.0, latitude=0.0, longitude=0.0))
        f.add_velocity(Velocity(timestamp=1.0, velocity=100.0))
        f.delete()

        f2 = Flight(db)
        assert f2.load("CCCCCC") is False
        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM positions WHERE icao_hex='CCCCCC'")
        assert cur.fetchone()[0] == 0

    def test_to_completed_flight_shape(self):
        from datetime import datetime
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1717100000.0
        f.last_message = 1717100060.0
        f.total_messages = 10
        f.aircraft = {"icao_hex": "A8AE7F", "registration": "N659DL", "military": False}
        f.ident = "DAL659"
        f.operator = {"airline_designator": "DAL", "source": "mictronics"}
        f.registrant = {"names": ["Delta Air Lines Inc"], "city": "Atlanta"}
        f.squawk = "1234"
        f.origin = {"icao_code": "KATL", "name": "Hartsfield-Jackson", "iata_code": None}
        f.destination = {"icao_code": "KLAX", "name": "Los Angeles Intl"}
        f.matched_rules = ["rule_1"]
        f.receiver_sources = ["1090"]
        f.save()

        cf = f.to_completed_flight()

        # _id is UUID-v7 string
        assert isinstance(cf.id, str)
        assert "-" in cf.id

        # military=False stripped
        assert "military" not in cf.aircraft

        # operator source key stripped
        assert "source" not in cf.operator

        # registrant is a sibling of aircraft/operator, not nested inside aircraft
        assert cf.registrant == {"names": ["Delta Air Lines Inc"], "city": "Atlanta"}
        assert "registrant" not in cf.aircraft

        # timestamps are UTC-aware datetimes
        assert cf.first_message.tzinfo is not None
        # origin/destination carry the full airport object; None-valued
        # keys are stripped (same as aircraft/operator/registrant)
        assert cf.origin == {"icao_code": "KATL", "name": "Hartsfield-Jackson"}
        assert cf.destination == {"icao_code": "KLAX", "name": "Los Angeles Intl"}
        assert cf.matched_rules == ["rule_1"]
        assert cf.receiver_sources == ["1090"]
        assert cf.force_archive is False

    def test_to_completed_flight_no_aircraft_sets_icao_hex(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "FFFFFF"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["978"]
        f.save()
        cf = f.to_completed_flight()
        assert cf.aircraft["icao_hex"] == "FFFFFF"

    def test_to_completed_flight_registrant_none_when_empty(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "FFFFFF"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["978"]
        f.save()
        cf = f.to_completed_flight()
        assert cf.registrant is None

    def test_to_completed_flight_force_archive_true(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["EXTERNAL"]
        f.force_archive = True
        f.save()
        cf = f.to_completed_flight()
        assert cf.receiver_sources == ["EXTERNAL"]
        assert cf.force_archive is True


class TestPositionVelocityDedup:
    """RabbitMQ redelivery (a normal at-least-once occurrence) can reprocess
    the same message twice; add_position()/add_velocity() must not leave
    duplicate rows behind, and the in-memory list must stay in sync with
    what's actually persisted."""

    def test_add_position_twice_same_timestamp_inserts_once(self):
        db = _make_migrated_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 1000.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        pos = Position(timestamp=1000.0, latitude=40.0, longitude=-73.0, altitude=5000)
        f.add_position(pos)
        f.add_position(pos)  # simulated redelivery of the identical message

        assert len(f.positions) == 1
        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM positions WHERE icao_hex='A8AE7F'")
        assert cur.fetchone()[0] == 1

    def test_add_velocity_twice_same_timestamp_inserts_once(self):
        db = _make_migrated_db()
        f = Flight(db)
        f.icao_hex = "BBBBBB"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        vel = Velocity(timestamp=1.0, velocity=450.0, heading=270.0, vertical_speed=500)
        f.add_velocity(vel)
        f.add_velocity(vel)

        assert len(f.velocities) == 1
        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM velocities WHERE icao_hex='BBBBBB'")
        assert cur.fetchone()[0] == 1

    def test_reload_matches_in_memory_list_after_duplicate_insert(self):
        """to_completed_flight()/to_dict() serialize self.positions directly
        rather than reloading -- a drift between the two would leak a
        duplicate into archived output even though the database correctly
        suppressed it."""
        db = _make_migrated_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 1000.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        pos = Position(timestamp=1000.0, latitude=40.0, longitude=-73.0, altitude=5000)
        f.add_position(pos)
        f.add_position(pos)

        f2 = Flight(db)
        f2.load("A8AE7F")
        assert len(f2.positions) == len(f.positions) == 1

    def test_different_timestamps_both_inserted(self):
        """Guards against an overly broad uniqueness key -- two genuinely
        distinct position reports must not be treated as duplicates."""
        db = _make_migrated_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1000.0
        f.last_message = 1001.0
        f.total_messages = 2
        f.receiver_sources = ["1090"]
        f.save()
        f.add_position(Position(timestamp=1000.0, latitude=40.0, longitude=-73.0, altitude=5000))
        f.add_position(Position(timestamp=1001.0, latitude=40.1, longitude=-73.1, altitude=5100))

        assert len(f.positions) == 2

    def test_migrate_schema_dedupes_preexisting_duplicate_rows(self):
        """A database from before this migration existed may already hold
        duplicate rows from past redeliveries -- CREATE UNIQUE INDEX would
        fail outright on those unless they're cleaned up first."""
        db = _make_db()  # schema only, no migration yet
        db.execute(
            "INSERT INTO positions (icao_hex, timestamp, latitude, longitude, altitude) "
            "VALUES ('A8AE7F', 1000.0, 40.0, -73.0, 5000)"
        )
        db.execute(
            "INSERT INTO positions (icao_hex, timestamp, latitude, longitude, altitude) "
            "VALUES ('A8AE7F', 1000.0, 40.0, -73.0, 5000)"
        )
        db.execute(
            "INSERT INTO velocities (icao_hex, timestamp, velocity, heading, vertical_speed) "
            "VALUES ('A8AE7F', 1000.0, 450.0, 270.0, 500)"
        )
        db.execute(
            "INSERT INTO velocities (icao_hex, timestamp, velocity, heading, vertical_speed) "
            "VALUES ('A8AE7F', 1000.0, 450.0, 270.0, 500)"
        )
        db.commit()

        _migrate_schema(db)  # must not raise, and must dedupe before indexing

        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM positions WHERE icao_hex='A8AE7F'")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM velocities WHERE icao_hex='A8AE7F'")
        assert cur.fetchone()[0] == 1

    def test_migrate_schema_is_idempotent_on_fresh_database(self):
        db = _make_db()
        _migrate_schema(db)
        _migrate_schema(db)  # must not raise on the second call


# ---------------------------------------------------------------------------
# #1841 — _update_flight's replacement for #1836's log-only implied-
# groundspeed diagnostic: PipeDecoder now actually *rejects* an implausible
# CPR position (never reaches `data` as latitude/longitude at all) instead
# of merely logging one that still got recorded. _decode_1090 surfaces the
# rejection as a transient "_position_rejected" marker in `data`;
# _update_flight pops it and logs with a flight_id.
# ---------------------------------------------------------------------------

class TestPositionRejectedLogging:
    def test_rejected_flag_logs_warning_with_flight_id_and_is_not_persisted(self, caplog):
        p, _ = _make_processor()
        icao_hex = "A8AE7F"
        t = 1_700_000_000.0

        with caplog.at_level(logging.WARNING, logger="message_processor"):
            with p._db_lock:
                p._update_flight(
                    {"icao_hex": icao_hex, "latitude": 28.4749, "longitude": -81.2797},
                    InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t, source="1090"),
                )
                assert caplog.text == ""

                # No latitude/longitude -- PipeDecoder already scrubbed
                # them -- only the transient rejection marker.
                rejected_data = {"icao_hex": icao_hex, "_position_rejected": True}
                p._update_flight(
                    rejected_data,
                    InboundMessage(raw="8DA8AE7F" + "11" * 10, icao_hex=icao_hex,
                                    received_at=t + 0.5, source="1090"),
                )

        assert "PipeDecoder rejected" in caplog.text
        assert icao_hex in caplog.text
        assert "8DA8AE7F" in caplog.text  # raw frame present for offline replay

        # The marker is transient -- popped, not left sitting in `data`.
        assert "_position_rejected" not in rejected_data

        # The rejected message must not have created a second position --
        # the first (good) sighting is still the only one on record.
        f = Flight(p._db)
        f.load(icao_hex)
        assert len(f.positions) == 1
        assert f.positions[-1].latitude == 28.4749
        assert f.positions[-1].longitude == -81.2797

    def test_no_rejection_flag_never_logs(self, caplog):
        p, _ = _make_processor()
        icao_hex = "A8AE7F"
        t = 1_700_000_000.0

        with caplog.at_level(logging.WARNING, logger="message_processor"):
            with p._db_lock:
                p._update_flight(
                    {"icao_hex": icao_hex, "latitude": 28.4749, "longitude": -81.2797},
                    InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t, source="1090"),
                )
                p._update_flight(
                    {"icao_hex": icao_hex, "latitude": 28.4756, "longitude": -81.2792},
                    InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t + 5.0, source="1090"),
                )

        assert caplog.text == ""


# ---------------------------------------------------------------------------
# #1841 — PipeDecoder integration, verified against real captured fixtures
# from #1835/#1836's diagnostic logging rather than synthetic data alone.
#
# C060C5's real frames are the exact bytes captured live (see #1841's issue
# body); the A4493F/ABB5E2 bad frames are likewise the real captured bytes.
# Since PipeDecoder needs a multi-message *track* to exercise its CPR
# pairing/bootstrap/motion-consistency logic (not just one message), each
# bad frame is preceded here by a synthetic-but-valid clean track built
# with _build_df17_airborne_position (see that helper's docstring above)
# rather than more real capture -- the issue's own text records the bad
# frame's raw bytes but only the clean track's *decoded* lat/lon/alt, not
# its raw bytes, so a synthetic (independently pms.decode()-verified)
# stand-in is the closest available approximation of "enough clean context
# to pass bootstrap," per the issue's own testing plan.
# ---------------------------------------------------------------------------

class TestPipeDecoderRegressionFixtures:
    def test_c060c5_resolves_to_atlantic_not_gulf_coast(self):
        # Real captured frames from #1841 (flight 06aaede5-640b-7519-8000-
        # 923eef33355a): the old pms.decode(raw, reference=<fixed receiver
        # lat/lon>) approach resolved these to two alternating Gulf-coast
        # points ~7.1nm apart (~29.477,-84.760 / ~29.471,-84.624) because
        # the aircraft's true position was outside the reference decode's
        # 180nm validity radius. PipeDecoder's reference-free global
        # pairing resolves the same bits to a single consistent Atlantic
        # position instead (~29.47,-77.70), consistent with this
        # aircraft's known route being over the Atlantic, not the
        # Gulf panhandle.
        p, _ = _make_processor()
        icao_hex = "C060C5"
        real_frames = [
            ("8DC060C558CD8752DDFC11838345", 20.139030),  # odd
            ("8DC060C558CD83A5B18D95A0187A", 23.170847),  # even
            ("8DC060C558CD875187FC19DD4214", 24.181517),  # odd
            ("8DC060C558CD83A5078D9801613B", 25.162990),  # even
        ]
        results = []
        for raw, t in real_frames:
            msg = InboundMessage(raw=raw, icao_hex=icao_hex, received_at=t, source="1090")
            results.append(p._decode_1090(msg))

        # None of the 4 real frames alone forms a 3-candidate bootstrap
        # cluster (they yield exactly 2 pairwise pairs), so PipeDecoder
        # correctly holds every one of them rather than ever emitting the
        # wrong Gulf-coast point -- the concrete regression this issue
        # fixes (100% of this flight's archived positions were wrong).
        for data in results:
            assert data is None or "latitude" not in data

        # A synthetic 5th/6th frame near the already-resolving Atlantic
        # position completes a 3-candidate pairwise-consistent cluster,
        # locking the bootstrap live -- this is the same real bit-level
        # CPR pairing math the 4 real frames above feed into, just with
        # one more corroborating pair so it releases without flush().
        raw5 = _build_df17_airborne_position(icao_hex, 40000, fflag=0, lat=29.4660, lon=-77.7010)
        raw6 = _build_df17_airborne_position(icao_hex, 40000, fflag=1, lat=29.4655, lon=-77.7005)
        p._decode_1090(InboundMessage(raw=raw5, icao_hex=icao_hex, received_at=25.66, source="1090"))
        data6 = p._decode_1090(InboundMessage(raw=raw6, icao_hex=icao_hex, received_at=26.17, source="1090"))

        assert data6 is not None
        assert data6["latitude"] == pytest.approx(29.4655, abs=0.01)
        assert data6["longitude"] == pytest.approx(-77.7005, abs=0.01)
        # Never the old Gulf-coast longitude band this flight actually
        # archived (~-84.6 to ~-84.76).
        assert data6["longitude"] > -80

    def _feed_clean_track(self, p, icao_hex, lat0, lon0, alt_ft, lat_step, lon_step,
                           count=6, dt=0.5, t0=0.0):
        """Feed `count` synthetic clean airborne-position messages (see
        _build_df17_airborne_position) to establish PipeDecoder's bootstrap
        cluster + airborne position reference for icao_hex before a real
        captured bad frame is replayed. Returns the timestamp after the
        last clean message."""
        t = t0
        for i in range(count):
            lat, lon = lat0 + lat_step * i, lon0 + lon_step * i
            raw = _build_df17_airborne_position(icao_hex, alt_ft, fflag=i % 2, lat=lat, lon=lon)
            p._decode_1090(InboundMessage(raw=raw, icao_hex=icao_hex, received_at=t, source="1090"))
            t += dt
        return t

    def test_a4493f_bad_frame_rejected_not_teleported(self):
        # Real captured bad frame from #1841 (flight 06aaedcb-ae53-7967-
        # 8000-442cd2c7bfe1): crc_valid=True, but resolves ~146nm from the
        # aircraft's established track (a CRC-lucky single-bit-corruption
        # phantom, per the issue). A synthetic clean track first
        # establishes PipeDecoder's bootstrap + position history/reference
        # near the real track's own last-known position (28.806, -80.951)
        # before the real bad frame is replayed.
        p, _ = _make_processor()
        icao_hex = "A4493F"
        t_after_clean = self._feed_clean_track(
            p, icao_hex, lat0=28.80629, lon0=-80.95075, alt_ft=34000,
            lat_step=-0.0004, lon_step=0.00020,
        )

        bad_msg = InboundMessage(
            raw="8DA4493F58AF85A51E1F2EF000CB", icao_hex=icao_hex,
            received_at=t_after_clean + 0.44, source="1090",
        )
        data = p._decode_1090(bad_msg)
        assert data is None or "latitude" not in data

    def test_abb5e2_bad_frame_rejected_not_teleported(self):
        # Real captured bad frame from #1841 (flight 06aaee2d-e6dd-76bd-
        # 8000-141be2a0231e) -- same shape as A4493F above: crc_valid=True,
        # ~146nm from an established clean track.
        p, _ = _make_processor()
        icao_hex = "ABB5E2"
        t_after_clean = self._feed_clean_track(
            p, icao_hex, lat0=28.55, lon0=-81.35, alt_ft=7375,
            lat_step=0.0005, lon_step=0.0003,
        )

        bad_msg = InboundMessage(
            raw="8DABB5E25829F25D735902FFE884", icao_hex=icao_hex,
            received_at=t_after_clean + 0.52, source="1090",
        )
        data = p._decode_1090(bad_msg)
        assert data is None or "latitude" not in data

    def test_a4493f_recovers_on_the_next_clean_message(self):
        # Matches the issue's own narrative: the message immediately after
        # the bad one lands back on the extrapolated curve and resolves
        # normally -- PipeDecoder's rejection doesn't poison the track.
        p, _ = _make_processor()
        icao_hex = "A4493F"
        lat0, lon0, lat_step, lon_step = 28.80629, -80.95075, -0.0004, 0.00020
        t_after_clean = self._feed_clean_track(
            p, icao_hex, lat0=lat0, lon0=lon0, alt_ft=34000,
            lat_step=lat_step, lon_step=lon_step,
        )
        bad_t = t_after_clean + 0.44
        p._decode_1090(InboundMessage(
            raw="8DA4493F58AF85A51E1F2EF000CB", icao_hex=icao_hex,
            received_at=bad_t, source="1090",
        ))

        next_lat, next_lon = lat0 + lat_step * 6, lon0 + lon_step * 6
        raw_next = _build_df17_airborne_position(icao_hex, 34000, fflag=0, lat=next_lat, lon=next_lon)
        data = p._decode_1090(InboundMessage(
            raw=raw_next, icao_hex=icao_hex, received_at=bad_t + 0.5, source="1090",
        ))
        assert data is not None
        assert data["latitude"] == pytest.approx(next_lat, abs=0.01)
        assert data["longitude"] == pytest.approx(next_lon, abs=0.01)


# ---------------------------------------------------------------------------
# #1880 — surface/taxi position (BDS 0,6) regression from #1841.
#
# #1841's PipeDecoder migration was correct for airborne (BDS 0,5) CPR --
# global pairing needs no external reference at all -- but surface CPR has
# no equivalent self-bootstrap: PipeDecoder's `surface_ref` constructor
# argument supplies the nearby known point surface CPR is always resolved
# relative to, and #1841 left it unset (`PipeDecoder()`, no args). Unset,
# `_resolve_pair` silently drops every surface pair before it ever reaches
# a result -- no exception, no log, no stat counter -- so surface positions
# never decoded at all, with zero test coverage to catch it.
#
# EVEN_FRAME/ODD_FRAME below are real captured DF18 BDS 0,6 frames from the
# jet1090 long_flight.csv corpus (ICAO 3A23FF, a taxiway at LFBO/Toulouse-
# Blagnac) -- lifted directly from pyModeS 3.6.0's own test suite
# (tests/test_pipe.py::TestPipeDecoderPairLogic::test_surface_pair_with_
# surface_ref / test_surface_pair_without_surface_ref_skips_resolution),
# not hand-crafted. The expected lat/lon and the LFBO reference coordinates
# (43.62910, 1.36382) also come from that same upstream source (pyModeS's
# shipped airport database, pyModeS/data/airports.py's "LFBO" entry) --
# used here as a (lat, lon) tuple, matching how main.py wires the
# configured receiver LATITUDE/LONGITUDE into `surface_ref` (a bare ICAO
# code string is also accepted by pyModeS but isn't what this repo passes).
# ---------------------------------------------------------------------------

class TestSurfacePositionSurfaceRef:
    ICAO_HEX = "3A23FF"
    EVEN_FRAME = "903a23ff426a38565950432ebf95"
    ODD_FRAME = "903a23ff426a4e65f7487a775d17"
    LFBO_LAT, LFBO_LON = 43.62910, 1.36382

    def _feed_pair_three_times(self, p, t0=0.0):
        """Real surface traffic naturally repeats the same even/odd pair
        many times a second; feeding it more than once (rather than just
        once) is what lets PipeDecoder's bootstrap-cluster logic release a
        position organically -- no private-state seeding needed, unlike
        the airborne fixtures above which lean on _position_history/
        _feed_clean_track for the same purpose. Returns the last result
        (from the final odd frame)."""
        result = None
        for i in range(3):
            p._decode_1090(InboundMessage(
                raw=self.EVEN_FRAME, icao_hex=self.ICAO_HEX,
                received_at=t0 + 2 * i, source="1090",
            ))
            result = p._decode_1090(InboundMessage(
                raw=self.ODD_FRAME, icao_hex=self.ICAO_HEX,
                received_at=t0 + 2 * i + 1, source="1090",
            ))
        return result

    def test_before_fix_no_receiver_location_surface_position_never_decodes(self):
        # #1841's regressed state: LATITUDE/LONGITUDE not configured ->
        # surface_ref is None, same as the bare PipeDecoder() this issue
        # replaces. The real surface pair never produces a position, no
        # matter how many times it repeats.
        p, _ = _make_processor()  # _minimal_config(): no latitude/longitude
        assert p._pipe_decoder._surface_ref is None

        result = self._feed_pair_three_times(p)

        assert result is None or "latitude" not in result
        assert p._pipe_decoder.stats["local_positions"] == 0

    def test_after_fix_receiver_location_configured_surface_position_decodes(self):
        # #1880's fix: LATITUDE/LONGITUDE configured wires into
        # PipeDecoder's surface_ref, and the same real frames now resolve
        # end-to-end through message-processor's actual decode pipeline
        # (_decode_1090), not just a direct pyModeS.decode() call.
        p, _ = _make_processor(
            _minimal_config() | {"latitude": self.LFBO_LAT, "longitude": self.LFBO_LON}
        )
        assert p._pipe_decoder._surface_ref == (self.LFBO_LAT, self.LFBO_LON)

        result = self._feed_pair_three_times(p)

        assert result is not None
        assert result["latitude"] == pytest.approx(43.62646, abs=0.001)
        assert result["longitude"] == pytest.approx(1.37476, abs=0.001)


# ---------------------------------------------------------------------------
# #1841 — brand-new-aircraft first-position latency, an intentional
# behavior change: no fixed reference means a freshly-appeared ICAO's
# first position is held until a CPR pair or bootstrap cluster resolves,
# rather than resolving instantly off a fixed receiver reference.
# ---------------------------------------------------------------------------

class TestBrandNewAircraftPositionLatency:
    def test_single_isolated_first_message_holds_position(self):
        p, _ = _make_processor()
        icao_hex = "A4493F"
        raw = _build_df17_airborne_position(icao_hex, 34000, fflag=1, lat=28.80629, lon=-80.95075)
        msg = InboundMessage(raw=raw, icao_hex=icao_hex, received_at=1.0, source="1090")

        data = p._decode_1090(msg)

        assert data is None or "latitude" not in data


# ---------------------------------------------------------------------------
# MessageProcessor._archive — live-path publish, mirroring receiver._publish()'s
# rmq_connected reset on a basic_publish failure
# ---------------------------------------------------------------------------

class TestProcessorArchive:
    def _make_completed_flight(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        return f.to_completed_flight()

    def _connected_processor(self):
        """A processor with a mocked channel + connection, wired so
        add_callback_threadsafe invokes the scheduled callback immediately
        -- standing in for the connection's own thread actually running
        its ioloop, without needing a second real thread in every test."""
        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True
        return p, mock_channel, mock_connection

    def test_archive_publishes_when_connected(self):
        p, mock_channel, mock_connection = self._connected_processor()

        p._archive(self._make_completed_flight())

        mock_connection.add_callback_threadsafe.assert_called_once()
        mock_channel.basic_publish.assert_called_once()
        assert mock_channel.basic_publish.call_args.kwargs["routing_key"] == ARCHIVE_QUEUE_NAME
        assert p._fallback.depth() == 0
        assert p._rmq_connected is True

    def test_archive_schedules_via_add_callback_threadsafe_not_channel_directly(self):
        """self._rmq_channel must only ever be touched by the thread
        running start_consuming() -- the eviction thread calling _archive()
        must go through add_callback_threadsafe, never basic_publish
        directly, even before the scheduled callback has actually run."""
        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()  # add_callback_threadsafe never invokes its callback here
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True

        p._archive(self._make_completed_flight())

        mock_connection.add_callback_threadsafe.assert_called_once()
        mock_channel.basic_publish.assert_not_called()
        # Not yet queued to fallback either -- the callback hasn't run to
        # decide success/failure.
        assert p._fallback.depth() == 0

    def test_archive_falls_back_when_not_connected(self):
        p, _ = _make_processor()
        p._rmq_connected = False

        p._archive(self._make_completed_flight())

        assert p._fallback.depth() == 1
        assert p._rmq_connected is False

    def test_archive_falls_back_when_scheduling_fails(self):
        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = RuntimeError("connection closed")
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True

        p._archive(self._make_completed_flight())

        assert p._rmq_connected is False
        assert p._fallback.depth() == 1

    def test_archive_callback_resets_rmq_connected_and_falls_back_on_publish_failure(self):
        """A live basic_publish failure is the only self-correcting path
        this component has — unlike the receiver, nothing else in
        _archive() ever flips rmq_connected back, so a failure inside the
        scheduled callback must set it False and queue the payload to the
        fallback itself, since the original caller can no longer observe
        the outcome synchronously."""
        p, mock_channel, mock_connection = self._connected_processor()
        mock_channel.basic_publish.side_effect = RuntimeError("boom")

        p._archive(self._make_completed_flight())

        assert p._rmq_connected is False
        assert p._fallback.depth() == 1

    def test_archive_publish_sets_mandatory_flag(self):
        """mandatory=True is what makes an unroutable publish raise instead
        of RabbitMQ silently dropping the message on the default
        exchange -- without it, a missing archive queue is
        indistinguishable from a successful publish."""
        p, mock_channel, mock_connection = self._connected_processor()

        p._archive(self._make_completed_flight())

        assert mock_channel.basic_publish.call_args.kwargs["mandatory"] is True

    def test_archive_falls_back_when_archive_queue_does_not_exist(self):
        """With publisher confirms enabled (self._rmq_channel.confirm_delivery()),
        an unroutable publish -- e.g. no archive queue bound because
        archive-processor isn't installed -- makes basic_publish() raise
        pika.exceptions.UnroutableError synchronously instead of the
        broker silently dropping the message. The payload must still fall
        back to the local SQLite retry queue rather than being lost, but
        unlike a genuine publish failure, this is not evidence the
        connection itself is unhealthy -- _rmq_connected must stay True."""
        p, mock_channel, mock_connection = self._connected_processor()
        mock_channel.basic_publish.side_effect = pika.exceptions.UnroutableError(
            [MagicMock()]
        )

        p._archive(self._make_completed_flight())

        assert p._rmq_connected is True
        assert p._fallback.depth() == 1


# Fallback queue put/drain/depth/dead-lettering is now covered by
# shared/tests/test_fallback_queue.py -- MessageProcessor just wires
# shared.FallbackQueue in, tested below via TestProcessorDrainFallback.


# ---------------------------------------------------------------------------
# MessageProcessor._drain_fallback — and its periodic-tick trigger from
# _telemetry_loop, alongside the existing RabbitMQ-reconnect trigger
# ---------------------------------------------------------------------------

def _synchronous_drain_thread():
    """Patch threading.Thread so drain_in_background's spawned thread runs
    synchronously in the caller's thread instead of racing the test's own
    assertions against a real background thread. Production code still
    spawns a genuine thread; this only affects the test."""
    class _ImmediateThread:
        def __init__(self, target=None, daemon=None, name=None):
            self._target = target

        def start(self):
            if self._target:
                self._target()

    return patch("message_processor.main.threading.Thread", _ImmediateThread)


class TestProcessorDrainFallback:
    def _connected_processor_with_queued_item(self):
        """A processor with one fallback row queued and a mocked
        channel + connection, wired so add_callback_threadsafe invokes the
        scheduled callback immediately -- standing in for the connection's
        own thread actually running its ioloop."""
        p, _ = _make_processor()
        p._fallback.put('{"_id": "a"}')
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        return p, mock_channel, mock_connection

    def test_drain_fallback_publishes_queued_items(self):
        p, mock_channel, mock_connection = self._connected_processor_with_queued_item()

        with _synchronous_drain_thread():
            p._drain_fallback()

        assert p._fallback.depth() == 0
        mock_connection.add_callback_threadsafe.assert_called_once()
        mock_channel.basic_publish.assert_called_once()
        assert mock_channel.basic_publish.call_args.kwargs["routing_key"] == ARCHIVE_QUEUE_NAME

    def test_drain_fallback_leaves_items_queued_on_publish_error(self):
        p, mock_channel, _ = self._connected_processor_with_queued_item()
        mock_channel.basic_publish.side_effect = ConnectionError("gone")

        with _synchronous_drain_thread():
            p._drain_fallback()

        assert p._fallback.depth() == 1

    def test_drain_fallback_resets_rmq_connected_on_publish_failure(self):
        """A failed basic_publish during draining is just as much evidence
        the connection is broken as a failed live-path publish — mirror
        _archive()'s handling (and the receiver's equivalent fix)."""
        p, mock_channel, _ = self._connected_processor_with_queued_item()
        mock_channel.basic_publish.side_effect = RuntimeError("boom")
        p._rmq_connected = True

        with _synchronous_drain_thread():
            p._drain_fallback()

        assert p._rmq_connected is False
        assert p._fallback.depth() == 1

    def test_drain_fallback_publish_sets_mandatory_flag(self):
        p, mock_channel, _ = self._connected_processor_with_queued_item()

        with _synchronous_drain_thread():
            p._drain_fallback()

        assert mock_channel.basic_publish.call_args.kwargs["mandatory"] is True

    def test_drain_fallback_leaves_items_queued_when_archive_queue_does_not_exist(self):
        """Same UnroutableError contract as _archive() itself -- draining
        must not treat a missing archive queue as a successful publish and
        drop the row. And, mirroring _archive()'s own fix, this is not
        evidence the connection itself is unhealthy -- _rmq_connected must
        stay True, unlike a genuine publish failure."""
        p, mock_channel, _ = self._connected_processor_with_queued_item()
        mock_channel.basic_publish.side_effect = pika.exceptions.UnroutableError(
            [MagicMock()]
        )
        p._rmq_connected = True

        with _synchronous_drain_thread():
            p._drain_fallback()

        assert p._rmq_connected is True
        assert p._fallback.depth() == 1

    def test_fallback_queue_classifies_unroutable_error_as_non_poison(self):
        """A deployment with no archive-processor never has an `archive`
        queue, so every publish returns UnroutableError forever. That must
        not be treated as poison -- the fallback queue is constructed with
        UnroutableError in non_poison_exceptions and a size cap on the
        retryable table instead of dead-lettering."""
        p, _ = _make_processor()
        assert pika.exceptions.UnroutableError in p._fallback._non_poison_exceptions
        assert p._fallback._retryable_max_bytes == DEFAULT_DEAD_LETTER_MAX_BYTES

        p._fallback.put('{"_id": "flight-1"}')
        for _ in range(30):  # far past the retry threshold
            p._fallback.drain(
                lambda _pl: (_ for _ in ()).throw(
                    pika.exceptions.UnroutableError([MagicMock()])
                )
            )
        assert p._fallback.dead_letter_depth() == 0
        assert p._fallback.depth() == 1

    def test_drain_fallback_falls_back_when_no_connection(self):
        """No RabbitMQ connection at all (never connected yet) must behave
        like any other publish failure -- leave the row queued -- rather
        than raising out of drain_in_background's background thread."""
        p, _ = _make_processor()
        p._fallback.put('{"_id": "a"}')
        p._rmq_connection = None

        with _synchronous_drain_thread():
            p._drain_fallback()

        assert p._fallback.depth() == 1

    def test_publish_schedules_via_add_callback_threadsafe_and_waits_for_it(self):
        """The drain thread's publish() closure must never touch
        self._rmq_channel directly -- only the connection's own thread may
        (see _rmq_channel's threading contract) -- and must block until
        the scheduled callback has actually run before returning, per
        drain()'s synchronous per-row contract. Verified here with a real
        background drain thread (not the synchronous-thread patch) and a
        callback held back until the test explicitly releases it."""
        p, _ = _make_processor()
        p._fallback.put('{"_id": "a"}')
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        captured: dict = {}
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: captured.setdefault("cb", cb)
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection

        p._drain_fallback()  # spawns a real background drain thread

        deadline = time.monotonic() + 2.0
        while "cb" not in captured and time.monotonic() < deadline:
            time.sleep(0.01)
        assert "cb" in captured, "publish() never scheduled via add_callback_threadsafe"
        mock_channel.basic_publish.assert_not_called()
        assert p._fallback.depth() == 1  # not yet removed -- callback hasn't run

        captured["cb"]()  # simulate the connection thread running the callback

        deadline = time.monotonic() + 2.0
        while p._fallback.depth() != 0 and time.monotonic() < deadline:
            time.sleep(0.01)
        mock_channel.basic_publish.assert_called_once()
        assert p._fallback.depth() == 0

    def _run_one_telemetry_tick(self, p) -> None:
        """Run the real _telemetry_loop for exactly one iteration, by
        making the mocked time.sleep set _shutdown so the loop body runs
        once and then exits — rather than re-implementing the loop's
        conditional in the test, which wouldn't actually exercise it."""
        def fake_sleep(_seconds):
            p._shutdown.set()

        with patch("message_processor.main.time.sleep", side_effect=fake_sleep), \
             patch.object(p, "_publish_telemetry"):
            p._telemetry_loop()

    def test_telemetry_loop_drains_when_connected(self):
        """The periodic tick must attempt a drain when RabbitMQ is
        connected — this is what lets a stuck/missed reconnect-triggered
        drain still recover on the next tick, since a publish
        failure can pin _rmq_connected False without the underlying
        connection ever raising AMQPConnectionError to re-enter
        _consume_loop's own reconnect-triggered drain."""
        p, _ = _make_processor()
        p._fallback.put('{"_id": "a"}')
        p._rmq_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_connection = mock_connection
        p._rmq_connected = True

        with _synchronous_drain_thread():
            self._run_one_telemetry_tick(p)

        assert p._fallback.depth() == 0

    def test_telemetry_tick_does_not_drain_when_disconnected(self):
        p, _ = _make_processor()
        p._fallback.put('{"_id": "a"}')
        p._rmq_connected = False

        self._run_one_telemetry_tick(p)

        assert p._fallback.depth() == 1

    def test_archive_unroutable_error_does_not_disable_periodic_drain(self):
        """Regression test: an UnroutableError from _archive()'s publish
        means the archive queue doesn't exist (e.g. archive-processor
        isn't installed) -- the connection itself stays healthy. Before
        the fix, this incorrectly latched _rmq_connected False, which in
        turn made the periodic drain tick above skip itself indefinitely
        -- even though nothing was actually wrong with RabbitMQ, directly
        contradicting that tick's own documented purpose of not depending
        on the edge-triggered reconnect flag. Confirm _rmq_connected
        stays True and the periodic sweep still drains on the very next
        tick."""
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        completed = f.to_completed_flight()

        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True
        mock_channel.basic_publish.side_effect = pika.exceptions.UnroutableError(
            [MagicMock()]
        )

        p._archive(completed)

        assert p._rmq_connected is True
        assert p._fallback.depth() == 1

        # Archive queue is routable again by the next tick (e.g.
        # archive-processor got installed) -- the periodic sweep must
        # still be enabled to pick this up, since it never depended on a
        # real reconnect happening.
        mock_channel.basic_publish.side_effect = None

        with _synchronous_drain_thread():
            self._run_one_telemetry_tick(p)

        assert p._fallback.depth() == 0


# ---------------------------------------------------------------------------
# _RateTracker
# ---------------------------------------------------------------------------

class TestRateTracker:
    def test_zero_rate_when_empty(self):
        rt = _RateTracker(window=30)
        assert rt.rate() == 0.0

    def test_rate_reflects_recent_messages(self):
        rt = _RateTracker(window=30)
        for _ in range(30):
            rt.record()
        assert 0.9 <= rt.rate() <= 1.1  # ~1/s


# ---------------------------------------------------------------------------
# _CounterAccumulator
# ---------------------------------------------------------------------------

class TestCounterAccumulator:
    def test_starts_at_zero(self):
        acc = _CounterAccumulator()
        assert acc.flush_and_reset() == 0

    def test_record_default_increments_by_one(self):
        acc = _CounterAccumulator()
        acc.record()
        acc.record()
        assert acc.flush_and_reset() == 2

    def test_record_accepts_explicit_amount(self):
        acc = _CounterAccumulator()
        acc.record(5)
        assert acc.flush_and_reset() == 5

    def test_flush_and_reset_zeroes_the_pending_delta(self):
        acc = _CounterAccumulator()
        acc.record(3)
        assert acc.flush_and_reset() == 3
        assert acc.flush_and_reset() == 0

    def test_record_after_flush_starts_a_fresh_delta(self):
        acc = _CounterAccumulator()
        acc.record()
        acc.flush_and_reset()
        acc.record()
        acc.record()
        assert acc.flush_and_reset() == 2

    def test_concurrent_record_calls_are_not_lost(self):
        acc = _CounterAccumulator()
        threads = [threading.Thread(target=acc.record) for _ in range(200)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert acc.flush_and_reset() == 200


# ---------------------------------------------------------------------------
# _flush_period_counters / _reset_lifetime_counters
#
# incr_period_counter.lua's own atomicity/expiry-on-creation semantics are
# covered live against real Redis by shared/tests/test_incr_period_counter_lua.py
# -- these tests only verify *this component's* side: which keys/periods it
# calls evalsha/incrby against, with what delta, and that a real UTC
# boundary rollover changes the EXPIREAT argument it computes.
# ---------------------------------------------------------------------------

class TestFlushPeriodCounters:
    def test_no_redis_calls_when_nothing_recorded(self):
        p, mock_redis = _make_processor()
        p._flush_period_counters()
        mock_redis.evalsha.assert_not_called()
        mock_redis.incrby.assert_not_called()

    def test_total_messages_processed_flushes_hour_today_lifetime(self):
        p, mock_redis = _make_processor()
        p._total_messages_processed.record(7)
        p._flush_period_counters()

        evalsha_keys = {c.args[2] for c in mock_redis.evalsha.call_args_list}
        assert metrics_total_messages_processed_key(p._id, "hour") in evalsha_keys
        assert metrics_total_messages_processed_key(p._id, "today") in evalsha_keys
        mock_redis.incrby.assert_called_once_with(
            metrics_total_messages_processed_key(p._id, "lifetime"), 7
        )
        for call in mock_redis.evalsha.call_args_list:
            assert call.args[3] == 7  # increment amount (ARGV[2])

    def test_registration_misses_flushes_hour_today_lifetime(self):
        p, mock_redis = _make_processor()
        p._registration_misses.record(2)
        p._flush_period_counters()

        evalsha_keys = {c.args[2] for c in mock_redis.evalsha.call_args_list}
        assert metrics_registration_misses_key(p._id, "hour") in evalsha_keys
        assert metrics_registration_misses_key(p._id, "today") in evalsha_keys
        mock_redis.incrby.assert_called_once_with(
            metrics_registration_misses_key(p._id, "lifetime"), 2
        )

    def test_operator_misses_has_no_hour_period(self):
        p, mock_redis = _make_processor()
        p._operator_misses.record(4)
        p._flush_period_counters()

        evalsha_keys = {c.args[2] for c in mock_redis.evalsha.call_args_list}
        assert metrics_operator_misses_key(p._id, "today") in evalsha_keys
        # "hour" isn't even a valid period for this metric (see
        # metrics_operator_misses_key's own validation) -- assert directly
        # against the raw key shape rather than via the builder.
        assert f"metrics:message_processor:{p._id}:operator_misses:hour" not in evalsha_keys
        mock_redis.incrby.assert_called_once_with(
            metrics_operator_misses_key(p._id, "lifetime"), 4
        )

    def test_zero_delta_metric_is_skipped_but_others_still_flush(self):
        p, mock_redis = _make_processor()
        p._total_messages_processed.record(1)
        # registration_misses / operator_misses left at zero.
        p._flush_period_counters()

        evalsha_keys = {c.args[2] for c in mock_redis.evalsha.call_args_list}
        assert metrics_registration_misses_key(p._id, "hour") not in evalsha_keys
        assert metrics_operator_misses_key(p._id, "today") not in evalsha_keys
        assert metrics_total_messages_processed_key(p._id, "hour") in evalsha_keys

    def test_hour_boundary_uses_real_utc_top_of_hour(self):
        p, mock_redis = _make_processor()
        p._total_messages_processed.record(1)
        fixed_now = datetime(2026, 8, 23, 14, 37, 0, tzinfo=timezone.utc)
        with patch("message_processor.main.datetime") as mock_dt:
            mock_dt.now.return_value = fixed_now
            p._flush_period_counters()

        expected_hour_boundary = int(
            datetime(2026, 8, 23, 15, 0, 0, tzinfo=timezone.utc).timestamp()
        )
        hour_call = next(
            c for c in mock_redis.evalsha.call_args_list
            if c.args[2] == metrics_total_messages_processed_key(p._id, "hour")
        )
        assert hour_call.args[4] == expected_hour_boundary

    def test_today_boundary_uses_real_utc_midnight(self):
        p, mock_redis = _make_processor()
        p._total_messages_processed.record(1)
        fixed_now = datetime(2026, 8, 23, 23, 59, 0, tzinfo=timezone.utc)
        with patch("message_processor.main.datetime") as mock_dt:
            mock_dt.now.return_value = fixed_now
            p._flush_period_counters()

        expected_today_boundary = int(
            datetime(2026, 8, 24, 0, 0, 0, tzinfo=timezone.utc).timestamp()
        )
        today_call = next(
            c for c in mock_redis.evalsha.call_args_list
            if c.args[2] == metrics_total_messages_processed_key(p._id, "today")
        )
        assert today_call.args[4] == expected_today_boundary

    def test_a_failed_flush_for_one_metric_does_not_block_the_others(self):
        p, mock_redis = _make_processor()
        p._total_messages_processed.record(1)
        p._registration_misses.record(1)

        def _evalsha(sha, numkeys, key, *rest):
            if "total_messages_processed" in key:
                raise ConnectionError("Redis unavailable")
            return 1

        mock_redis.evalsha.side_effect = _evalsha
        p._flush_period_counters()  # must not raise

        registration_keys = {
            c.args[2] for c in mock_redis.evalsha.call_args_list
            if "registration_misses" in c.args[2]
        }
        assert metrics_registration_misses_key(p._id, "hour") in registration_keys


class TestKeyedCounterAccumulator:
    def test_records_per_key(self):
        acc = _KeyedCounterAccumulator()
        acc.record("rule_a")
        acc.record("rule_a")
        acc.record("rule_b", 3)
        assert acc.flush_and_reset() == {"rule_a": 2, "rule_b": 3}

    def test_flush_clears_pending(self):
        acc = _KeyedCounterAccumulator()
        acc.record("rule_a")
        assert acc.flush_and_reset() == {"rule_a": 1}
        assert acc.flush_and_reset() == {}

    def test_thread_safety(self):
        acc = _KeyedCounterAccumulator()
        keys = ["rule_a", "rule_b", "rule_c"]

        def worker():
            for _ in range(1000):
                for k in keys:
                    acc.record(k)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert acc.flush_and_reset() == {k: 4000 for k in keys}


class TestRuleTriggerCounting:
    def test_records_once_per_matched_rule_on_update(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        p._rules_engine.evaluate.return_value = [
            {"identifier": "rule1", "name": "", "description": "", "conditions": []},
            {"identifier": "rule2", "name": "", "description": "", "conditions": []},
        ]
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)

        assert p._rule_trigger_counts.flush_and_reset() == {"rule1": 1, "rule2": 1}

    def test_no_record_when_no_rules_match(self):
        p, _ = _make_processor()
        p._rules_engine.evaluate.return_value = []
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)
        assert p._rule_trigger_counts.flush_and_reset() == {}


class TestFlushRuleTriggerCounts:
    def test_nothing_recorded_makes_no_redis_call(self):
        p, mock_redis = _make_processor()
        p._flush_rule_trigger_counts()
        mock_redis.pipeline.assert_not_called()

    def test_flushes_lifetime_and_today_with_ttl(self):
        p, mock_redis = _make_processor()
        p._rule_trigger_counts.record("rule_a", 5)
        p._rule_trigger_counts.record("rule_b", 2)

        fixed_now = datetime(2026, 8, 23, 14, 37, 0, tzinfo=timezone.utc)
        with patch("message_processor.main.datetime") as mock_dt:
            mock_dt.now.return_value = fixed_now
            p._flush_rule_trigger_counts()

        pipe = mock_redis.pipeline.return_value
        incrby_calls = {(c.args[0], c.args[1]) for c in pipe.incrby.call_args_list}
        assert (rule_trigger_lifetime_key("rule_a"), 5) in incrby_calls
        assert (rule_trigger_day_key("rule_a", "2026-08-23"), 5) in incrby_calls
        assert (rule_trigger_lifetime_key("rule_b"), 2) in incrby_calls
        assert (rule_trigger_day_key("rule_b", "2026-08-23"), 2) in incrby_calls
        expire_calls = {(c.args[0], c.args[1]) for c in pipe.expire.call_args_list}
        assert (rule_trigger_day_key("rule_a", "2026-08-23"), RULE_TRIGGER_DAY_TTL_SECONDS) in expire_calls
        pipe.execute.assert_called_once()

    def test_flush_clears_the_accumulator(self):
        p, _ = _make_processor()
        p._rule_trigger_counts.record("rule_a")
        p._flush_rule_trigger_counts()
        assert p._rule_trigger_counts.flush_and_reset() == {}

    def test_redis_error_is_swallowed(self):
        p, mock_redis = _make_processor()
        p._rule_trigger_counts.record("rule_a")
        mock_redis.pipeline.return_value.execute.side_effect = ConnectionError("Redis unavailable")
        p._flush_rule_trigger_counts()  # must not raise


class TestResetLifetimeCounters:
    def test_deletes_all_three_lifetime_keys(self):
        p, mock_redis = _make_processor()
        p._reset_lifetime_counters()
        mock_redis.delete.assert_called_once_with(
            metrics_registration_misses_key(p._id, "lifetime"),
            metrics_operator_misses_key(p._id, "lifetime"),
            metrics_total_messages_processed_key(p._id, "lifetime"),
        )

    def test_redis_error_is_swallowed(self):
        p, mock_redis = _make_processor()
        mock_redis.delete.side_effect = ConnectionError("Redis unavailable")
        p._reset_lifetime_counters()  # must not raise

    def test_start_resets_lifetime_before_any_flush(self):
        """A container restart must zero the lifetime counters -- verified
        by restarting a processor mid-session (Redis already holding a
        nonzero lifetime value from "before") and confirming start() clears
        it, while never touching the hour/today keys."""
        p, mock_redis = _make_processor()
        with patch.object(p, "_connect_mqtt"), \
             patch.object(p, "_load_flight_ttl_seconds"), \
             patch("message_processor.main.threading.Thread"), \
             patch.object(p, "_consume_loop"):
            p._rules_engine.reload_if_changed.return_value = None
            p.start()

        mock_redis.delete.assert_called_once_with(
            metrics_registration_misses_key(p._id, "lifetime"),
            metrics_operator_misses_key(p._id, "lifetime"),
            metrics_total_messages_processed_key(p._id, "lifetime"),
        )
        # Hour/today keys are never DELETEd anywhere -- they live purely in
        # Redis with their own EXPIREAT, requiring no boot-time handling.
        for call in mock_redis.delete.call_args_list:
            for key in call.args:
                assert "hour" not in key
                assert ":today" not in key


class TestOnMessageRecordsTotalMessagesProcessed:
    def test_valid_message_increments_total_messages_processed(self):
        p, _ = _make_processor()
        msg = InboundMessage(raw="deadbeef", icao_hex="A8AE7F", received_at=time.time(), source="1090")
        with patch.object(p, "_process"):
            p._on_message(MagicMock(), MagicMock(delivery_tag=1), None, msg.model_dump_json().encode())
        assert p._total_messages_processed.flush_and_reset() == 1

    def test_unparseable_body_does_not_increment(self):
        # A malformed AMQP envelope fails before InboundMessage even
        # parses -- a different, exceptionally rare failure class from a
        # corrupt ADS-B payload (which *does* count -- see
        # _decode_1090/_decode_978 returning None after this point).
        p, _ = _make_processor()
        p._on_message(MagicMock(), MagicMock(delivery_tag=1), None, b"not valid json")
        assert p._total_messages_processed.flush_and_reset() == 0

    def test_corrupt_decode_still_increments(self):
        # Matches messages_per_second's existing behavior: counted at
        # _on_message, before _decode_1090/_decode_978 is ever attempted --
        # so a message that decodes to nothing still counts.
        p, _ = _make_processor()
        msg = InboundMessage(raw="00", icao_hex="A8AE7F", received_at=time.time(), source="1090")
        p._on_message(MagicMock(), MagicMock(delivery_tag=1), None, msg.model_dump_json().encode())
        assert p._total_messages_processed.flush_and_reset() == 1


# ---------------------------------------------------------------------------
# _TimeTracker
# ---------------------------------------------------------------------------

class TestTimeTracker:
    def test_avg(self):
        tt = _TimeTracker()
        tt.record(100.0)
        tt.record(200.0)
        assert tt.avg_ms() == 150.0

    def test_hwm_resets_on_read(self):
        tt = _TimeTracker()
        tt.record_hwm(500)
        tt.record_hwm(200)
        assert tt.hwm_ms_and_reset() == 500
        assert tt.hwm_ms_and_reset() == 0  # reset

    def test_reset_clears_avg(self):
        tt = _TimeTracker()
        tt.record(100.0)
        tt.reset()
        assert tt.avg_ms() == 0.0

    def test_hwm_preserves_full_float_precision(self):
        """record_hwm() -> hwm_ms_and_reset() must not round or truncate
        anywhere in the path -- processing_time_hwm_ms publishes this
        value as-is, with any display-side rounding left to Home
        Assistant's suggested_display_precision, not Python."""
        tt = _TimeTracker()
        tt.record_hwm(2.5583304843038)
        assert tt.hwm_ms_and_reset() == 2.5583304843038

    def test_hwm_and_reset_return_type_is_float(self):
        tt = _TimeTracker()
        tt.record_hwm(3.0)
        assert isinstance(tt.hwm_ms_and_reset(), float)
        # And the post-reset zero value is a float too, not an int --
        # matches hwm_ms_and_reset()'s -> float type hint.
        assert isinstance(tt.hwm_ms_and_reset(), float)


# ---------------------------------------------------------------------------
# MESSAGE_PROCESSOR_ID and the consistent-hash exchange binding
# ---------------------------------------------------------------------------

class TestMessageProcessorIdentity:
    """MESSAGE_PROCESSOR_ID is any string unique across the deployment, and
    it names both the input queue and the Redis duplicate-ID guard key."""

    def test_queue_name_uses_the_id_verbatim(self):
        p, _ = _make_processor(message_processor_id="7")
        assert p._queue_name == "skyfollower-message-processor-7"

    def test_heartbeat_key_uses_the_id_verbatim(self):
        p, mock_redis = _make_processor(message_processor_id="7")
        mock_redis.set.return_value = True

        p._claim_message_processor_id()

        assert mock_redis.set.call_args.args[0] == message_processor_heartbeat_key(
            "7"
        )

    def test_duplicate_id_still_exits(self):
        p, mock_redis = _make_processor(message_processor_id="7")
        mock_redis.set.return_value = None

        with pytest.raises(SystemExit):
            p._claim_message_processor_id()

    def test_main_passes_the_id_through_without_coercion(self):
        cfg = _minimal_config()
        cfg["message_processor_id"] = "7"
        with patch("message_processor.main.load_config", return_value=cfg), \
             patch("message_processor.main.MessageProcessor") as MockProcessor, \
             patch("message_processor.main.signal.signal"):
            processor_main()

        assert MockProcessor.call_args.args[1] == "7"

    def test_main_requires_the_id(self):
        # Everything else present, so the exit can only be about the ID.
        env = {
            "RABBITMQ_HOST": "localhost",
            "RABBITMQ_USERNAME": "u",
            "RABBITMQ_PASSWORD": "p",
            "REDIS_HOST": "localhost",
            "REDIS_PASSWORD": "p",
            "MQTT_HOST": "localhost",
            "MQTT_USERNAME": "u",
            "MQTT_PASSWORD": "p",
            "LATITUDE": "0",
            "LONGITUDE": "0",
            "MESSAGE_PROCESSOR_ID": "",
        }
        with patch.dict(os.environ, env), pytest.raises(SystemExit):
            processor_main()


class TestConsumeLoopExchangeBinding:
    """Each processor owns its queue: it declares the shared exchange
    topology and binds its own queue to it, rather than consuming from a
    queue some receiver pre-declared."""

    def _run_one_connect(self, p) -> MagicMock:
        channel = MagicMock()
        channel.start_consuming.side_effect = lambda: p._shutdown.set()
        with patch("message_processor.main.pika.BlockingConnection") as MockConnection:
            MockConnection.return_value.channel.return_value = channel
            p._consume_loop()
        return channel

    def test_declares_the_hash_exchange_with_its_alternate_exchange(self):
        p, _ = _make_processor()
        channel = self._run_one_connect(p)

        channel.exchange_declare.assert_any_call(
            exchange=ADSB_EXCHANGE,
            exchange_type="x-consistent-hash",
            durable=True,
            arguments={"alternate-exchange": ADSB_UNROUTABLE_EXCHANGE},
        )

    def test_binds_its_own_queue_with_weight_one(self):
        p, _ = _make_processor(message_processor_id="7")
        channel = self._run_one_connect(p)

        channel.queue_declare.assert_any_call(
            queue="skyfollower-message-processor-7", durable=True
        )
        channel.queue_bind.assert_any_call(
            queue="skyfollower-message-processor-7", exchange=ADSB_EXCHANGE, routing_key="1"
        )
        channel.basic_consume.assert_called_once_with(
            queue="skyfollower-message-processor-7", on_message_callback=p._on_message
        )

    def test_sets_prefetch_count_above_one(self):
        """Each queue has exactly one consumer here (bound via the
        consistent-hash exchange), so prefetch_count=1's fair-dispatch
        rationale doesn't apply -- it was pure per-message round-trip
        serialization capping throughput at ~200 msg/sec. Pin >1 rather
        than the exact tuned value, so this doesn't churn on every future
        retune."""
        p, _ = _make_processor()
        channel = self._run_one_connect(p)

        channel.basic_qos.assert_called_once()
        _, kwargs = channel.basic_qos.call_args
        assert kwargs["prefetch_count"] > 1

    def test_enables_publisher_confirms(self):
        """confirm_delivery() must be enabled once the channel is
        (re)established -- it's what makes basic_publish() synchronous and
        raise pika.exceptions.UnroutableError for an unroutable archive
        publish, instead of RabbitMQ silently dropping the message. See
        TestProcessorArchive/TestProcessorDrainFallback's
        UnroutableError-falls-back-to-SQLite coverage."""
        p, _ = _make_processor()
        channel = self._run_one_connect(p)

        channel.confirm_delivery.assert_called_once()


# ---------------------------------------------------------------------------
# _consume_loop must recover when the archive publish path latches
# _rmq_connected False while start_consuming() keeps delivering inbound
# messages on a still-open connection (the broker blocking publishers via a
# disk-free alarm, not dropping the socket).
# ---------------------------------------------------------------------------


class TestConsumeLoopRecoversFromLatchedDisconnect:
    def test_force_reconnect_if_stale_breaks_consuming_when_flag_latched_false(self):
        p, _ = _make_processor()
        channel = MagicMock()
        conn = MagicMock()
        conn.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = channel
        p._rmq_connection = conn
        p._rmq_connected = False

        p._force_rmq_reconnect_if_stale()

        channel.stop_consuming.assert_called_once()

    def test_force_reconnect_if_stale_is_noop_when_connected(self):
        p, _ = _make_processor()
        channel = MagicMock()
        p._rmq_channel = channel
        p._rmq_connection = MagicMock()
        p._rmq_connected = True

        p._force_rmq_reconnect_if_stale()

        channel.stop_consuming.assert_not_called()

    def test_force_reconnect_if_stale_is_noop_with_no_live_connection(self):
        p, _ = _make_processor()
        p._rmq_connected = False
        p._rmq_connection = None
        p._rmq_channel = None

        p._force_rmq_reconnect_if_stale()  # must not raise

    def test_telemetry_tick_forces_reconnect_when_flag_latched_false(self):
        p, _ = _make_processor()
        channel = MagicMock()
        conn = MagicMock()
        conn.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = channel
        p._rmq_connection = conn
        p._rmq_connected = False

        def fake_sleep(_seconds):
            p._shutdown.set()

        with patch("message_processor.main.time.sleep", side_effect=fake_sleep), \
             patch.object(p, "_publish_telemetry"), \
             patch.object(p, "_flush_period_counters"):
            p._telemetry_loop()

        channel.stop_consuming.assert_called_once()

    def test_latched_disconnect_during_consume_forces_reconnect_and_revalidates(self):
        p, _ = _make_processor()

        state: dict = {"connects": 0}

        def make_conn(*_args, **_kwargs):
            state["connects"] += 1
            n = state["connects"]
            conn = MagicMock()
            channel = MagicMock()
            conn.channel.return_value = channel

            def start_consuming():
                if n == 1:
                    # An archive publish failed against the blocked broker
                    # while this connection kept delivering inbound
                    # messages; the watchdog breaks start_consuming().
                    p._rmq_connected = False
                    return
                state["connected_on_reconnect"] = p._rmq_connected
                p._shutdown.set()

            channel.start_consuming.side_effect = start_consuming
            return conn

        with patch("message_processor.main.pika.BlockingConnection", side_effect=make_conn), \
             patch("message_processor.main.time.sleep", lambda _s: None):
            p._consume_loop()

        assert state["connects"] >= 2
        assert state["connected_on_reconnect"] is True


# ---------------------------------------------------------------------------
# MessageProcessor enrichment logic (unit tests with mocked Redis)
# ---------------------------------------------------------------------------

class TestProcessorEnrichment:
    def _make_processor(self):
        cfg = _minimal_config()
        with patch("message_processor.main.DATA_DIR", tempfile.mkdtemp()), \
             patch("message_processor.main.redis_lib.Redis") as MockRedis, \
             patch("message_processor.main.RulesEngine"), \
             patch("message_processor.main.pathlib.Path"), \
             patch.object(MessageProcessor, "_claim_message_processor_id"):
            mock_redis = MagicMock()
            mock_redis.script_load.return_value = "abc123sha"
            MockRedis.return_value = mock_redis
            p = MessageProcessor(cfg, message_processor_id="0")
            p._redis = mock_redis
            p._merge_sha = "abc123sha"
            p._db = _make_db()
            return p, mock_redis

    def test_enrich_aircraft_populates_from_redis(self):
        p, mock_redis = self._make_processor()
        aircraft_data = {"icao_hex": "A8AE7F", "registration": "N659DL", "type_designator": "B763"}
        mock_redis.evalsha.return_value = json.dumps(aircraft_data)

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._enrich_aircraft(f)

        assert f.aircraft["registration"] == "N659DL"
        mock_redis.evalsha.assert_called_once_with("abc123sha", 0, "A8AE7F")

    def test_enrich_aircraft_increments_miss_on_cache_miss(self):
        # A registration miss is recorded in-memory only -- never a
        # synchronous Redis call on this path (see _flush_period_counters(),
        # called only from the telemetry thread).
        p, mock_redis = self._make_processor()
        mock_redis.evalsha.return_value = None

        f = Flight(p._db)
        f.icao_hex = "ZZZZZZ"
        p._enrich_aircraft(f)

        assert p._registration_misses.flush_and_reset() == 1
        assert p._operator_misses.flush_and_reset() == 0
        mock_redis.incr.assert_not_called()
        assert f.aircraft.get("icao_hex") == "ZZZZZZ"

    def test_enrich_aircraft_strips_registry_wake_turbulence_category(self):
        # wake_turbulence_category is receiver-decode-only -- a merged Redis
        # document (still possibly carrying a registry-sourced value, until
        # the data-runner side stops writing it) must never seed the field.
        p, mock_redis = self._make_processor()
        aircraft_data = {
            "icao_hex": "A8AE7F", "registration": "N659DL",
            "wake_turbulence_category": "heavy",
        }
        mock_redis.evalsha.return_value = json.dumps(aircraft_data)

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._enrich_aircraft(f)

        assert f.aircraft["registration"] == "N659DL"
        assert "wake_turbulence_category" not in f.aircraft

    def test_enrich_aircraft_moves_registrant_to_flight_registrant(self):
        # registrant is an entity describing the aircraft's legal owner, the
        # same category of thing as flight.operator -- not a property of the
        # airframe, so it must not stay nested in the merged aircraft dict.
        p, mock_redis = self._make_processor()
        registrant = {"names": ["Delta Air Lines Inc"], "city": "Atlanta"}
        aircraft_data = {
            "icao_hex": "A8AE7F", "registration": "N659DL", "registrant": registrant,
        }
        mock_redis.evalsha.return_value = json.dumps(aircraft_data)

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._enrich_aircraft(f)

        assert f.registrant == registrant
        assert "registrant" not in f.aircraft

    def test_enrich_aircraft_no_registrant_leaves_flight_registrant_empty(self):
        p, mock_redis = self._make_processor()
        mock_redis.evalsha.return_value = json.dumps({"icao_hex": "A8AE7F", "registration": "N659DL"})

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._enrich_aircraft(f)

        assert f.registrant == {}

    def test_enrich_aircraft_no_registration_key_written(self):
        p, mock_redis = self._make_processor()
        aircraft_data = {"icao_hex": "A8AE7F", "registration": "N659DL"}
        mock_redis.evalsha.return_value = json.dumps(aircraft_data)

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._enrich_aircraft(f)

        for call in mock_redis.set.call_args_list:
            assert not str(call).startswith("registration:")

    def test_enrich_operator_skips_us_tail_number(self):
        p, mock_redis = self._make_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.ident = "N12345"  # US registration
        f.aircraft = {}
        p._enrich_operator(f)
        mock_redis.json.return_value.get.assert_not_called()

    def test_enrich_operator_attempts_lookup_for_military_aircraft(self):
        # A military-flagged aircraft is no longer blanket-skipped -- some
        # government/special-use operators (FAA telephony Section 4: state
        # fire departments, FEMA, the Commemorative Air Force's "TORA TORA
        # TORA") are plausibly flown by aircraft flagged military in the
        # registry, and previously could never resolve an operator even
        # when a real match existed. See runners/us-faa-telephony-designators.
        p, mock_redis = self._make_processor()
        mock_redis.json.return_value.get.return_value = {
            "airline_designator": "FEMA", "name": "Federal Emergency Management Agency",
        }

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.ident = "FEMA1"
        f.aircraft = {"military": True}
        f.operator = {}
        p._enrich_operator(f)

        assert f.operator["airline_designator"] == "FEMA"
        mock_redis.json.return_value.get.assert_called_once_with(operator_key("FEMA"))

    def test_enrich_operator_military_aircraft_still_misses_when_no_match(self):
        # No correctness regression for the common case: a military
        # aircraft whose ident prefix matches no operator:{designator} key
        # just misses like any other lookup, counted the same way.
        p, mock_redis = self._make_processor()
        mock_redis.json.return_value.get.return_value = None

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.ident = "RCH123"
        f.aircraft = {"military": True}
        f.operator = {}
        p._enrich_operator(f)

        assert f.operator == {}
        assert p._operator_misses.flush_and_reset() == 1

    def test_enrich_operator_extracts_prefix(self):
        # operator:{designator} is a RedisJSON document -- .json().get()
        # returns the decoded dict directly, not a JSON string (unlike the
        # plain GET this replaced, which raised WRONGTYPE against a real
        # instance; a test mocking plain .get() never caught that).
        p, mock_redis = self._make_processor()
        mock_redis.json.return_value.get.return_value = {"airline_designator": "DAL", "name": "Delta"}

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.ident = "DAL659"
        f.aircraft = {}
        f.operator = {}
        p._enrich_operator(f)

        assert f.operator["airline_designator"] == "DAL"
        mock_redis.json.return_value.get.assert_called_once_with(operator_key("DAL"))

    def test_enrich_operator_miss_recorded_separately_from_registration_misses(self):
        # Fixes the historical mis-attribution bug: an operator-lookup miss
        # must never increment registration_misses. Both are pure in-memory
        # accumulator records -- no synchronous Redis call here either.
        p, mock_redis = self._make_processor()
        mock_redis.json.return_value.get.return_value = None

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.ident = "DAL659"
        f.aircraft = {}
        p._enrich_operator(f)

        assert p._operator_misses.flush_and_reset() == 1
        assert p._registration_misses.flush_and_reset() == 0
        mock_redis.incr.assert_not_called()


# ---------------------------------------------------------------------------
# _route_ready / _maybe_resolve_route — route:{ident} leg resolution
#
# The heuristics themselves (proximity, heading-vs-bearing, cross-track
# sanity check) are unit tested in isolation in test_route_resolver.py;
# these tests cover the message-processor-side wiring: resolution runs the
# moment ident/position/altitude/heading are all known for a flight (not at
# archive time), at most once per flight, and never for an ident that's
# just the aircraft's own tail number.
# ---------------------------------------------------------------------------

def _evalsha_dispatch(route_sha: str, route_return=None, aircraft_return=None):
    """mock_redis.evalsha is shared between merge_aircraft.lua (icao_hex)
    and route_airports.lua (ident) calls -- dispatch on which sha was
    passed so a test can control each independently."""
    def _side_effect(sha, _numkeys, *_args):
        if sha == route_sha:
            return route_return
        return aircraft_return

    return _side_effect


class TestRouteReady:
    def _make_flight(self, p, ident="", registration=None) -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-route-ready"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.ident = ident
        if registration is not None:
            f.aircraft = {"icao_hex": "A8AE7F", "registration": registration}
        f.save()
        return f

    def test_not_ready_without_ident(self):
        p, _ = _make_processor()
        f = self._make_flight(p, ident="")
        assert p._route_ready(f) is False

    def test_not_ready_when_ident_matches_registration(self):
        p, _ = _make_processor()
        f = self._make_flight(p, ident="VPCKA", registration="VP-CKA")
        f.add_position(Position(timestamp=1.0, latitude=1.0, longitude=1.0, altitude=1000))
        f.add_velocity(Velocity(timestamp=1.0, heading=90))
        assert p._route_ready(f) is False

    def test_not_ready_without_altitude(self):
        p, _ = _make_processor()
        f = self._make_flight(p, ident="DAL659")
        f.add_position(Position(timestamp=1.0, latitude=1.0, longitude=1.0, altitude=None))
        f.add_velocity(Velocity(timestamp=1.0, heading=90))
        assert p._route_ready(f) is False

    def test_not_ready_without_heading(self):
        p, _ = _make_processor()
        f = self._make_flight(p, ident="DAL659")
        f.add_position(Position(timestamp=1.0, latitude=1.0, longitude=1.0, altitude=1000))
        f.add_velocity(Velocity(timestamp=1.0, heading=None))
        assert p._route_ready(f) is False

    def test_ready_when_all_conditions_met(self):
        p, _ = _make_processor()
        f = self._make_flight(p, ident="DAL659")
        f.add_position(Position(timestamp=1.0, latitude=1.0, longitude=1.0, altitude=1000))
        f.add_velocity(Velocity(timestamp=1.0, heading=90))
        assert p._route_ready(f) is True

    def test_ready_regardless_of_arrival_order(self):
        """Altitude/heading recorded on earlier messages than the ident
        still counts -- readiness is checked against the flight's full
        history, not just this message's fields."""
        p, _ = _make_processor()
        f = self._make_flight(p, ident="")
        f.add_position(Position(timestamp=1.0, latitude=1.0, longitude=1.0, altitude=1000))
        f.add_velocity(Velocity(timestamp=1.0, heading=90))
        assert p._route_ready(f) is False  # no ident yet
        f.ident = "DAL659"
        assert p._route_ready(f) is True


class TestMaybeResolveRoute:
    def _make_ready_flight(self, p, ident="DAL659", positions=None, velocities=None) -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-resolve-route"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.ident = ident
        f.save()
        for pos in positions or [(37.0, -79.0, 35000)]:
            f.add_position(Position(timestamp=1.0, latitude=pos[0], longitude=pos[1], altitude=pos[2]))
        for vel in velocities or [(90,)]:
            f.add_velocity(Velocity(timestamp=1.0, heading=vel[0]))
        return f

    def test_not_triggered_until_ready(self):
        p, mock_redis = _make_processor()
        f = self._make_ready_flight(p, positions=[(37.0, -79.0, None)])  # no altitude yet

        p._maybe_resolve_route(f)

        mock_redis.evalsha.assert_not_called()
        assert f.route_resolution_attempted is False

    def test_resolves_direct_two_airport_route(self):
        p, mock_redis = _make_processor()
        airports = [
            {"icao_code": "KJFK", "latitude": 40.6398, "longitude": -73.7789},
            {"icao_code": "KATL", "latitude": 33.6367, "longitude": -84.4281},
        ]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_ready_flight(p)

        p._maybe_resolve_route(f)

        mock_redis.evalsha.assert_called_once_with(p._route_sha, 0, "DAL659")
        assert f.origin == airports[0]
        assert f.destination == airports[1]
        assert f.route_resolution_attempted is True

    def test_zero_padded_ident_normalized_before_lookup(self):
        """A broadcast ident with a zero-padded flight number is normalized
        to canonical form for the route-lookup key only -- flight.ident
        itself keeps the value as broadcast."""
        p, mock_redis = _make_processor()
        airports = [
            {"icao_code": "LFPG", "latitude": 49.0097, "longitude": 2.5479},
            {"icao_code": "KJFK", "latitude": 40.6398, "longitude": -73.7789},
        ]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_ready_flight(p, ident="AFR0096")

        p._maybe_resolve_route(f)

        mock_redis.evalsha.assert_called_once_with(p._route_sha, 0, "AFR96")
        assert f.ident == "AFR0096"

    def test_leaves_unset_when_no_route_known(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return="[]")
        f = self._make_ready_flight(p)

        p._maybe_resolve_route(f)

        assert f.origin is None
        assert f.destination is None
        assert f.route_resolution_attempted is True

    def test_no_route_known_logs_debug_with_redis_response(self, caplog):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return="[]")
        f = self._make_ready_flight(p, ident="DAL659")

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            p._maybe_resolve_route(f)

        assert "DAL659" in caplog.text
        assert "A8AE7F" in caplog.text
        assert "[]" in caplog.text

    def test_sanity_check_rejection_leaves_unset(self):
        """Real-world case: a flight's actual track ran ~800nm from the
        KMSP-KMKE great-circle line -- the route entry was bogus for this
        flight, and neither field should be set."""
        p, mock_redis = _make_processor()
        airports = [
            {"icao_code": "KMSP", "latitude": 44.882, "longitude": -93.222},
            {"icao_code": "KMKE", "latitude": 42.947, "longitude": -87.897},
        ]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_ready_flight(p, ident="BOGUS1", positions=[(25.0, -90.0, 35000)])

        p._maybe_resolve_route(f)

        assert f.origin is None
        assert f.destination is None

    def test_sanity_check_rejection_logs_debug_with_reason_and_redis_response(self, caplog):
        """The requested DEBUG log: what route_airports.lua returned, and
        why the candidate was rejected."""
        p, mock_redis = _make_processor()
        airports = [
            {"icao_code": "KMSP", "latitude": 44.882, "longitude": -93.222},
            {"icao_code": "KMKE", "latitude": 42.947, "longitude": -87.897},
        ]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_ready_flight(p, ident="BOGUS1", positions=[(25.0, -90.0, 35000)])

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            p._maybe_resolve_route(f)

        assert "BOGUS1" in caplog.text
        assert "KMSP" in caplog.text and "KMKE" in caplog.text
        assert "sanity check" in caplog.text

    def test_redis_error_leaves_unset_but_marks_attempted(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.side_effect = RuntimeError("boom")
        f = self._make_ready_flight(p)

        p._maybe_resolve_route(f)

        assert f.origin is None
        assert f.destination is None
        assert f.route_resolution_attempted is True

    def test_does_not_requery_redis_once_attempted(self):
        """The one-shot guard: a valid ident with no known route must not
        be re-queried against Redis on every subsequent message."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return="[]")
        f = self._make_ready_flight(p)

        p._maybe_resolve_route(f)
        p._maybe_resolve_route(f)
        p._maybe_resolve_route(f)

        mock_redis.evalsha.assert_called_once()


class TestMaybeResolveRouteHeadingStability:
    """A multi-leg route whose heading hasn't stabilized yet (a single
    reading, or a genuinely circling/holding aircraft) must not be marked
    route_resolution_attempted -- it's re-evaluated on later messages once
    more heading samples arrive -- but the fetched airport records are
    cached so the retry never repeats the Redis round trip (the
    storm-holding-pattern scenario)."""

    KJFK = {"icao_code": "KJFK", "latitude": 40.6398, "longitude": -73.7789}
    KMIA = {"icao_code": "KMIA", "latitude": 25.7959, "longitude": -80.2870}
    KMCO = {"icao_code": "KMCO", "latitude": 28.4294, "longitude": -81.3089}

    def _make_flight(self, p, ident="DAL659") -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-heading-stability"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.ident = ident
        f.save()
        return f

    def test_single_heading_sample_defers_without_marking_attempted(self):
        p, mock_redis = _make_processor()
        airports = [self.KJFK, self.KMIA, self.KMCO, self.KJFK]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_flight(p)
        f.add_position(Position(timestamp=1.0, latitude=30.3, longitude=-81.0, altitude=22000))
        f.add_velocity(Velocity(timestamp=1.0, heading=350))

        p._maybe_resolve_route(f)

        assert f.route_resolution_attempted is False
        assert f.origin is None
        assert f.destination is None
        mock_redis.evalsha.assert_called_once()  # fetched once, cached
        assert f.route_candidate_airports == json.dumps(airports)

    def test_retry_uses_cached_airports_not_a_second_redis_call(self):
        p, mock_redis = _make_processor()
        airports = [self.KJFK, self.KMIA, self.KMCO, self.KJFK]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_flight(p)
        f.add_position(Position(timestamp=1.0, latitude=30.3, longitude=-81.0, altitude=22000))
        f.add_velocity(Velocity(timestamp=1.0, heading=350))

        p._maybe_resolve_route(f)  # first call: fetches + caches, defers
        p._maybe_resolve_route(f)  # retry: still only one sample -- still deferred
        p._maybe_resolve_route(f)

        assert f.route_resolution_attempted is False
        mock_redis.evalsha.assert_called_once()

    def test_stabilizes_after_more_samples_without_a_second_redis_call(self):
        """Once enough consistent headings accumulate, the same holding
        heading (~350deg) is trusted -- but the along-track sanity check
        still rejects the wrong leg it would otherwise match, all without
        ever calling Redis a second time."""
        p, mock_redis = _make_processor()
        airports = [self.KJFK, self.KMIA, self.KMCO, self.KJFK]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))
        f = self._make_flight(p)
        f.add_position(Position(timestamp=1.0, latitude=30.3, longitude=-81.0, altitude=22000))
        f.add_velocity(Velocity(timestamp=1.0, heading=350))

        p._maybe_resolve_route(f)
        assert f.route_resolution_attempted is False

        for t, heading in enumerate((349, 351, 350), start=2):
            f.add_velocity(Velocity(timestamp=float(t), heading=heading))
            p._maybe_resolve_route(f)

        assert f.route_resolution_attempted is True
        assert f.origin is None
        assert f.destination is None  # along-track check rejects KMIA->KMCO
        mock_redis.evalsha.assert_called_once()


class TestWakeTurbulenceCategoryLiveOverwrite:
    """wake_turbulence_category has exactly one writer (live decode) --
    each new reading replaces the last one outright, no first-wins
    protection (unlike the old setdefault-based merge)."""

    def test_later_message_overwrites_earlier_value(self):
        p, mock_redis = _make_processor()
        icao_hex = "A8AE7F"
        t = 1_700_000_000.0

        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "wake_turbulence_category": "medium"},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t, source="1090"),
            )
        f = Flight(p._db)
        f.load(icao_hex)
        assert f.aircraft["wake_turbulence_category"] == "medium"

        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "wake_turbulence_category": "heavy"},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t + 1, source="1090"),
            )
        f = Flight(p._db)
        f.load(icao_hex)
        assert f.aircraft["wake_turbulence_category"] == "heavy"


class TestEmitterCategoryForwarding:
    """The raw emitter category rides in flight.aircraft like adsb_version --
    first sighting wins (a stable airframe property), and it reaches the map
    metadata payload inside the `aircraft` sub-object."""

    def test_first_sighting_wins(self):
        p, _ = _make_processor()
        icao_hex = "A8AE7F"
        t = 1_700_000_000.0

        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "emitter_category": "A5"},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t, source="1090"),
            )
            p._update_flight(
                {"icao_hex": icao_hex, "emitter_category": "A3"},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t + 1, source="1090"),
            )
        f = Flight(p._db)
        f.load(icao_hex)
        assert f.aircraft["emitter_category"] == "A5"

    def test_not_forwarded_to_completed_flight_when_absent(self):
        p, _ = _make_processor()
        icao_hex = "A8AE7F"
        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "wake_turbulence_category": "heavy"},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=1_700_000_000.0, source="1090"),
            )
        f = Flight(p._db)
        f.load(icao_hex)
        assert "emitter_category" not in f.aircraft

    def test_rides_in_map_metadata_aircraft_subobject(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = 1757000000.0
        f.last_message = 1757000000.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.aircraft = {"icao_hex": "A8AE7F", "emitter_category": "A7"}
        f.ident = "DAL2"
        f.save()

        p._maybe_publish_map_metadata(f, time.time())

        payload = _sent_payload(mock_sock)
        assert payload["type"] == "metadata"
        assert payload["aircraft"]["emitter_category"] == "A7"

    def test_change_gated_metadata_carries_flight_ttl_seconds(self):
        p, _ = _make_processor()
        p._flight_ttl_seconds = 450
        mock_sock = _enable_map_udp(p)
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = f.last_message = 1757000000.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.aircraft = {"icao_hex": "A8AE7F"}
        f.save()

        p._maybe_publish_map_metadata(f, time.time())

        assert _sent_payload(mock_sock)["flight_ttl_seconds"] == 450


class TestRulesEngineHwmNanoseconds:
    """rules_engine_hwm_ns measures a single evaluate() call in
    nanoseconds, not milliseconds -- ms resolution would mostly read 0-1
    for this in-process, no-I/O call."""

    def test_evaluate_duration_recorded_in_nanoseconds(self):
        p, _ = _make_processor()
        icao_hex = "A8AE7F"
        msg = InboundMessage(
            raw="00" * 14, icao_hex=icao_hex, received_at=1_700_000_000.0, source="1090"
        )

        # 1 microsecond of "elapsed" monotonic time -> 1000 nanoseconds.
        # _update_flight's rules-timing block is the only caller of
        # time.monotonic() reached here (route resolution never fires --
        # no ident on this message).
        times = iter([100.0, 100.000001])
        with patch("message_processor.main.time.monotonic", side_effect=lambda: next(times)):
            with p._db_lock:
                p._update_flight({"icao_hex": icao_hex}, msg)

        hwm_ns = p._rules_time.hwm_ms_and_reset()
        assert hwm_ns == pytest.approx(1000.0, rel=1e-6)


class TestMessageLatencyHwmEndToEnd:
    """message_latency_hwm_ms is receipt-through-processed (wall clock,
    time.time() - msg.received_at) -- a superset of processing_time_hwm_ms
    (message-processor-internal decode+state-update work only, monotonic
    clock), so it must never read narrower, and must surface RabbitMQ
    queue wait time processing_time_hwm_ms can't see at all."""

    def _run_on_message(self, p, received_at: float) -> None:
        # raw="00"*14 decodes to DF0 with no tracked fields populated (see
        # TestDecode1090.test_message_type_with_no_tracked_fields_dropped),
        # so _process() returns immediately without touching Redis/the
        # rules engine -- keeps processing_time_hwm_ms genuinely small
        # without needing to mock enrichment for this test.
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=received_at, source="1090")
        method = MagicMock(delivery_tag=1)
        p._on_message(MagicMock(), method, None, msg.model_dump_json().encode())

    def test_latency_is_at_least_processing_time_under_normal_operation(self):
        p, _ = _make_processor()
        self._run_on_message(p, time.time())  # received "just now" -- no queue backlog

        latency_hwm = p._message_latency.hwm_ms_and_reset()
        processing_hwm = p._processing_time.hwm_ms_and_reset()
        assert latency_hwm >= processing_hwm

    def test_elevated_latency_under_simulated_queue_backlog_while_processing_time_stays_low(self):
        """A message stamped as received several seconds in the past
        (simulating time spent queued in RabbitMQ under backpressure) must
        show elevated message_latency_hwm_ms, while processing_time_hwm_ms
        -- which only measures work done after delivery -- stays low."""
        p, _ = _make_processor()
        backlog_seconds = 5.0
        self._run_on_message(p, time.time() - backlog_seconds)

        latency_hwm = p._message_latency.hwm_ms_and_reset()
        processing_hwm = p._processing_time.hwm_ms_and_reset()

        assert latency_hwm >= backlog_seconds * 1000
        assert processing_hwm < 1000  # genuinely fast -- no real backlog in decode/state-update
        assert latency_hwm > processing_hwm


class TestUpdateFlightTriggersRouteResolution:
    """End-to-end through _update_flight: resolution fires mid-flight, the
    moment the last of ident/position/altitude/heading arrives -- not at
    archive time -- and never re-fires afterward."""

    def test_resolves_as_soon_as_all_fields_present_across_messages(self):
        p, mock_redis = _make_processor()
        airports = [
            {"icao_code": "KJFK", "latitude": 40.6398, "longitude": -73.7789},
            {"icao_code": "KATL", "latitude": 33.6367, "longitude": -84.4281},
        ]
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, route_return=json.dumps(airports))

        icao_hex = "A8AE7F"
        t = 1_700_000_000.0

        # Message 1: ident only.
        with p._db_lock:
            p._update_flight({"icao_hex": icao_hex, "ident": "DAL659"},
                              InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t, source="1090"))
        mock_redis.evalsha.assert_called_once()  # aircraft enrichment only

        # Message 2: position + altitude, still no heading.
        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "latitude": 37.0, "longitude": -79.0, "altitude": 35000},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t + 1, source="1090"),
            )
        f = Flight(p._db)
        f.load(icao_hex)
        assert f.route_resolution_attempted is False

        # Message 3: heading arrives (alongside velocity, as a real airborne
        # velocity message would) -- all four conditions now satisfied.
        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "velocity": 450, "heading": 20},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t + 2, source="1090"),
            )

        f = Flight(p._db)
        f.load(icao_hex)
        assert f.route_resolution_attempted is True
        assert f.origin == airports[0]
        assert f.destination == airports[1]

    def test_never_triggers_for_tail_number_ident(self):
        p, mock_redis = _make_processor()
        aircraft = {"icao_hex": "A8AE7F", "registration": "VP-CKA"}
        mock_redis.evalsha.side_effect = _evalsha_dispatch(p._route_sha, aircraft_return=json.dumps(aircraft))

        icao_hex = "A8AE7F"
        t = 1_700_000_000.0
        with p._db_lock:
            p._update_flight(
                {"icao_hex": icao_hex, "ident": "VPCKA", "latitude": 1.0, "longitude": 1.0,
                 "altitude": 1000, "velocity": 200, "heading": 90},
                InboundMessage(raw="00" * 14, icao_hex=icao_hex, received_at=t, source="1090"),
            )

        f = Flight(p._db)
        f.load(icao_hex)
        assert f.route_resolution_attempted is False
        mock_redis.evalsha.assert_called_once()  # aircraft enrichment only, no route lookup


# ---------------------------------------------------------------------------
# Telemetry — one retained topic per stat
# ---------------------------------------------------------------------------

class TestTelemetryPayload:
    """Tests for _publish_telemetry()'s one-retained-topic-per-stat behaviour."""

    def _make_processor(self) -> MessageProcessor:
        with patch("message_processor.main.DATA_DIR", tempfile.mkdtemp()), \
             patch("message_processor.main.redis_lib.Redis"):
            p = MessageProcessor(_minimal_config(), message_processor_id="0")
        return p

    def test_correct_base_topic(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_telemetry()
        topics = [c.args[0] for c in mock_mqtt.publish.call_args_list]
        assert all(t.startswith("SkyFollower/message-processor/0/statistic/") for t in topics)

    def test_retained(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_telemetry()
        for call in mock_mqtt.publish.call_args_list:
            assert call.kwargs.get("retain") is True

    def test_payload_fields(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_telemetry()
        base = "SkyFollower/message-processor/0/statistic"
        topics = {c.args[0] for c in mock_mqtt.publish.call_args_list}
        expected = {
            "started_at", "messages_per_second", "processing_time_hwm_ms",
            "message_latency_hwm_ms", "rules_engine_hwm_ns",
            "local_archive_queue_depth", "active_flights",
        }
        assert {f"{base}/{name}" for name in expected}.issubset(topics)

    def test_publishes_config_version_short_hashes(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._rules_engine._rules_version = "f" * 56 + "deadbeef"
        p._rules_engine._areas_version = "0" * 56 + "cafef00d"
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        base = "SkyFollower/message-processor/0/statistic"
        # Last 8 chars only -- truncation is publish-boundary only; the
        # engine still holds the full hash.
        assert calls[f"{base}/rules_version"] == "deadbeef"
        assert calls[f"{base}/areas_version"] == "cafef00d"
        assert p._rules_engine.rules_version == "f" * 56 + "deadbeef"

    def test_config_version_is_unknown_before_first_load(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        base = "SkyFollower/message-processor/0/statistic"
        assert calls[f"{base}/rules_version"] == "unknown"
        assert calls[f"{base}/areas_version"] == "unknown"

    def test_config_version_ha_discovery_has_no_state_class_or_unit(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        configs = {
            c.args[0]: json.loads(c.args[1])
            for c in mock_mqtt.publish.call_args_list
            if c.args[0].startswith("homeassistant/")
        }
        for field, name in (("rules_version", "Rules Version"), ("areas_version", "Areas Version")):
            cfg = configs[f"homeassistant/sensor/SkyFollower_message_processor_0_{field}/config"]
            assert cfg["name"] == name
            assert "state_class" not in cfg
            assert "unit_of_measurement" not in cfg
            assert cfg["state_topic"] == f"SkyFollower/message-processor/0/statistic/{field}"

    def test_does_not_self_publish_period_counters(self):
        # registration_misses/operator_misses/total_messages_processed and
        # the now-removed aircraft_type_misses are write-only from this
        # component's perspective -- core-health publishes them on its
        # behalf (see _flush_period_counters()). Neither the MQTT state
        # topics nor their HA discovery entries should ever come from here.
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_telemetry()
        p._publish_ha_autodiscovery()
        published = {c.args[0] for c in mock_mqtt.publish.call_args_list}
        forbidden_fields = (
            "registration_misses_hour", "registration_misses_today", "registration_misses_lifetime",
            "operator_misses_today", "operator_misses_lifetime",
            "total_messages_processed_hour", "total_messages_processed_today",
            "total_messages_processed_lifetime",
            "aircraft_type_misses_hour", "aircraft_type_misses_today",
        )
        for field in forbidden_fields:
            assert f"SkyFollower/message-processor/0/statistic/{field}" not in published
            assert not any(
                topic.endswith(f"_{field}/config") for topic in published
            )

    def test_processing_time_hwm_not_avg(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._processing_time.record(10.0)
        p._processing_time.record_hwm(10.0)
        p._processing_time.record(50.0)
        p._processing_time.record_hwm(50.0)
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        assert calls["SkyFollower/message-processor/0/statistic/processing_time_hwm_ms"] == "50.0"

    def test_processing_time_hwm_publishes_full_float_precision(self):
        """No Python-side rounding anywhere between record_hwm() and the
        published MQTT payload -- rounding is display-side only (Home
        Assistant's suggested_display_precision on the HA discovery
        entry, asserted separately below)."""
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._processing_time.record_hwm(2.5583304843038)
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        assert calls["SkyFollower/message-processor/0/statistic/processing_time_hwm_ms"] == \
            "2.5583304843038"

    def test_processing_time_ha_discovery_sets_suggested_display_precision(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        configs = {
            c.args[0]: json.loads(c.args[1])
            for c in mock_mqtt.publish.call_args_list
            if c.args[0].startswith("homeassistant/")
        }
        cfg = configs["homeassistant/sensor/SkyFollower_message_processor_0_processing_time_hwm_ms/config"]
        assert cfg["suggested_display_precision"] == 1

    def test_message_latency_hwm_publishes_full_float_precision(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._message_latency.record_hwm(340.71234567)
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        assert calls["SkyFollower/message-processor/0/statistic/message_latency_hwm_ms"] == \
            "340.71234567"

    def test_message_latency_ha_discovery_alongside_processing_time(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        configs = {
            c.args[0]: json.loads(c.args[1])
            for c in mock_mqtt.publish.call_args_list
            if c.args[0].startswith("homeassistant/")
        }
        cfg = configs["homeassistant/sensor/SkyFollower_message_processor_0_message_latency_hwm_ms/config"]
        assert cfg["unit_of_measurement"] == "ms"
        assert cfg["suggested_display_precision"] == 1
        assert cfg["state_topic"] == "SkyFollower/message-processor/0/statistic/message_latency_hwm_ms"

    def test_rules_engine_hwm_ha_discovery_uses_ns_unit_and_precision(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        configs = {
            c.args[0]: json.loads(c.args[1])
            for c in mock_mqtt.publish.call_args_list
            if c.args[0].startswith("homeassistant/")
        }
        cfg = configs["homeassistant/sensor/SkyFollower_message_processor_0_rules_engine_hwm_ns/config"]
        assert cfg["unit_of_measurement"] == "ns"
        assert cfg["suggested_display_precision"] == 0
        assert cfg["state_topic"] == "SkyFollower/message-processor/0/statistic/rules_engine_hwm_ns"
        assert "homeassistant/sensor/SkyFollower_message_processor_0_rules_engine_hwm_ms/config" \
            not in configs

    def test_no_publish_when_mqtt_not_connected(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = False
        p._publish_telemetry()
        mock_mqtt.publish.assert_not_called()

    def test_ha_autodiscovery_uses_direct_state_topic(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        base = "SkyFollower/message-processor/0/statistic/"
        for call in mock_mqtt.publish.call_args_list:
            if call.args[0].startswith("homeassistant/"):
                cfg = json.loads(call.args[1])
                assert "value_template" not in cfg
                assert cfg["state_topic"].startswith(base)

    def test_ha_autodiscovery_no_avg_processing_time(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        for call in mock_mqtt.publish.call_args_list:
            assert "avg_processing_time_ms" not in call[0][0]

    def test_started_at_ha_discovery_matches_receiver_vernacular(self):
        # "Start Time" + device_class: timestamp -- matching receiver's
        # existing started_at sensor pattern exactly.
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        configs = {
            c.args[0]: json.loads(c.args[1])
            for c in mock_mqtt.publish.call_args_list
            if c.args[0].startswith("homeassistant/")
        }
        cfg = configs["homeassistant/sensor/SkyFollower_message_processor_0_started_at/config"]
        assert cfg["name"] == "Start Time"
        assert cfg["device_class"] == "timestamp"
        assert "state_class" not in cfg
        assert cfg["state_topic"] == "SkyFollower/message-processor/0/statistic/started_at"

    def test_telemetry_publishes_rabbitmq_connected_true(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._rmq_connected = True
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        assert calls["SkyFollower/message-processor/0/statistic/rabbitmq_connected"] == "True"

    def test_telemetry_publishes_rabbitmq_connected_false(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._rmq_connected = False
        p._publish_telemetry()
        calls = {c.args[0]: c.args[1] for c in mock_mqtt.publish.call_args_list}
        assert calls["SkyFollower/message-processor/0/statistic/rabbitmq_connected"] == "False"

    def test_ha_discovery_includes_rabbitmq_connected(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        configs = {
            c.args[0]: json.loads(c.args[1])
            for c in mock_mqtt.publish.call_args_list
            if c.args[0].startswith("homeassistant/")
        }
        cfg = configs["homeassistant/sensor/SkyFollower_message_processor_0_rabbitmq_connected/config"]
        assert cfg["name"] == "RabbitMQ Connected"
        assert cfg["icon"] == "mdi:rabbit"
        assert cfg["state_topic"] == "SkyFollower/message-processor/0/statistic/rabbitmq_connected"
        assert "availability_topic" in cfg

    def test_has_entity_name_set_on_every_discovery_payload(self):
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        discovery_calls = [c for c in mock_mqtt.publish.call_args_list if c.args[0].startswith("homeassistant/")]
        assert discovery_calls
        for call in discovery_calls:
            assert json.loads(call.args[1])["has_entity_name"] is True

    def test_object_id_and_unique_id_unchanged_by_entity_name_flag(self):
        """has_entity_name only affects the displayed `name` -- object_id
        and unique_id must keep tracking the bare field name so existing
        entity_ids don't churn."""
        p = self._make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        p._publish_ha_autodiscovery()
        for call in mock_mqtt.publish.call_args_list:
            if not call.args[0].startswith("homeassistant/"):
                continue
            cfg = json.loads(call.args[1])
            field = call.args[0].split("/")[2].replace("SkyFollower_message_processor_0_", "")
            assert cfg["unique_id"] == f"SkyFollower_message_processor_0_{field}"
            assert cfg["object_id"] == f"SkyFollower_message_processor_0_{field}"


# ---------------------------------------------------------------------------
# Telemetry -- active_flights COUNT(*) must not hold self._db_lock
#
# self._db_lock also guards every _update_flight() call on the main
# consuming thread (see _process()), so a slow COUNT(*) held under that
# same lock stalls per-message processing for the query's full duration.
# WAL mode gives the read snapshot isolation without the lock, so
# _publish_telemetry() must not acquire self._db_lock around this query.
# ---------------------------------------------------------------------------

class TestTelemetryActiveFlightsNoLock:
    def _make_processor(self) -> MessageProcessor:
        with patch("message_processor.main.DATA_DIR", tempfile.mkdtemp()), \
             patch("message_processor.main.redis_lib.Redis"):
            p = MessageProcessor(_minimal_config(), message_processor_id="0")
        return p

    def test_active_flights_query_never_acquires_db_lock(self):
        """Direct check of the acceptance criterion: swap in a spy lock and
        confirm _publish_telemetry() never touches it at all."""
        p = self._make_processor()
        p._mqtt = MagicMock()
        p._mqtt_connected = True
        spy_lock = MagicMock(wraps=p._db_lock)
        p._db_lock = spy_lock

        p._publish_telemetry()

        spy_lock.acquire.assert_not_called()
        spy_lock.__enter__.assert_not_called()

    def test_message_thread_not_stalled_by_slow_active_flights_query(self):
        """Soak-style regression test for the reported symptom: with a
        deliberately slow COUNT(*) in flight on the telemetry thread (stood
        in for a large `flights` table so the test is fast and
        deterministic rather than depending on actually inserting enough
        rows to measure), the main thread must still be able to acquire
        self._db_lock -- exactly what _update_flight() does for every
        message -- essentially immediately instead of waiting on the
        query."""
        p = self._make_processor()
        p._mqtt = MagicMock()
        p._mqtt_connected = True

        query_started = threading.Event()
        release_query = threading.Event()

        # sqlite3.Connection/Cursor are immutable C types -- neither one's
        # methods can be patched in place -- so stand a thin proxy pair in
        # front of the real connection/cursor instead, swapped onto
        # self._db only for the telemetry thread's duration, that stalls
        # specifically on the active_flights query.
        class _SlowCountCursor:
            def __init__(self, real_cursor):
                self._real = real_cursor

            def execute(self, sql, *args, **kwargs):
                if sql.strip() == "SELECT COUNT(*) FROM flights":
                    query_started.set()
                    release_query.wait(timeout=5)
                self._real.execute(sql, *args, **kwargs)
                return self

            def __getattr__(self, name):
                return getattr(self._real, name)

        class _SlowCountConnection:
            def __init__(self, real_db):
                self._real = real_db

            def cursor(self):
                return _SlowCountCursor(self._real.cursor())

            def __getattr__(self, name):
                return getattr(self._real, name)

        real_db = p._db

        def run_telemetry():
            p._db = _SlowCountConnection(real_db)
            try:
                p._publish_telemetry()
            finally:
                p._db = real_db

        telemetry_thread = threading.Thread(target=run_telemetry)
        telemetry_thread.start()
        try:
            assert query_started.wait(timeout=2), "COUNT(*) never started"

            # The slow COUNT(*) is now deliberately stalled mid-query on the
            # telemetry thread. Acquiring self._db_lock here simulates the
            # main thread's per-message _update_flight() call -- it must
            # not be blocked waiting on the telemetry thread's read.
            acquire_start = time.monotonic()
            with p._db_lock:
                pass
            acquire_elapsed = time.monotonic() - acquire_start
        finally:
            release_query.set()
            telemetry_thread.join(timeout=5)

        assert acquire_elapsed < 0.5, (
            f"self._db_lock acquisition took {acquire_elapsed:.3f}s while the "
            "active_flights COUNT(*) was in flight -- _publish_telemetry() "
            "must not hold self._db_lock around that query"
        )


# ---------------------------------------------------------------------------
# Crash-durable active store
# ---------------------------------------------------------------------------

class TestCrashRecovery:
    """The active store is restored from its snapshot; a process restart
    (crash or deliberate stop, handled identically) must recover it without
    eagerly archiving based on wall-clock time elapsed while the process
    was down."""

    def _write_active_flights_db(self, data_dir, icao_hex, last_message, flight_id="pre-crash-id"):
        path = os.path.join(data_dir, "active_flights.db")
        db = sqlite3.connect(path)
        db.executescript(_SCHEMA)
        db.execute(
            "INSERT INTO flights (icao_hex, flight_id, first_message, last_message, "
            "total_messages, aircraft, ident, operator, squawk, origin, destination, "
            "matched_rules, receiver_sources, force_archive) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (icao_hex, flight_id, last_message - 10, last_message, 5,
             "{}", "", "{}", "", None, None, '["rule_a"]', '["1090"]', 0),
        )
        db.commit()
        db.close()

    def test_recovers_flight_without_archiving(self):
        data_dir = tempfile.mkdtemp()
        # 10 minutes old — would look wall-clock-stale against a 300s TTL,
        # the exact scenario a naive wall-clock eviction check gets wrong.
        old_last_message = time.time() - 600
        self._write_active_flights_db(data_dir, "A8AE7F", old_last_message)

        p, _ = _make_processor(_minimal_config(), data_dir=data_dir)

        # message_clock floors at the recovered flight's last_message, not
        # at wall-clock "now" — see MessageProcessor.__init__.
        assert p._message_clock == pytest.approx(old_last_message)

        f = Flight(p._db)
        assert f.load("A8AE7F") is True
        assert f.matched_rules == ["rule_a"]
        assert f.flight_id == "pre-crash-id"

        # A periodic eviction sweep right after startup must not archive it
        # — message_clock hasn't advanced past its TTL window yet.
        p._evict_stale()
        f2 = Flight(p._db)
        assert f2.load("A8AE7F") is True

    def test_empty_store_uses_wall_clock(self):
        cfg = _minimal_config()
        p, _ = _make_processor(cfg)
        assert p._message_clock == pytest.approx(time.time(), abs=5)


# ---------------------------------------------------------------------------
# Per-message gap check
# ---------------------------------------------------------------------------

class TestPerMessageGapCheck:
    def test_gap_beyond_ttl_archives_old_and_starts_new(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None  # aircraft enrichment miss

        old_time = 1_700_000_000.0
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "old-flight-id"
        f.first_message = old_time - 100
        f.last_message = old_time
        f.total_messages = 5
        f.matched_rules = ["rule_a"]
        f.receiver_sources = ["1090"]
        f.save()

        ttl = p._flight_ttl_seconds
        new_time = old_time + ttl + 50  # gap exceeds ttl

        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=new_time, source="1090")
        data = {"icao_hex": "A8AE7F"}

        with p._db_lock:
            p._update_flight(data, msg)

        # Old flight landed in the local fallback (no RabbitMQ connected in
        # this test — MessageProcessor was never start()ed).
        assert p._fallback.depth() == 1

        # A fresh row now exists for the same icao_hex, not an extension of
        # the old one.
        f2 = Flight(p._db)
        assert f2.load("A8AE7F") is True
        assert f2.flight_id != "old-flight-id"
        assert f2.matched_rules == []
        assert f2.total_messages == 1
        assert f2.first_message == new_time

    def test_gap_within_ttl_extends_existing_flight(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        old_time = 1_700_000_000.0
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "same-flight-id"
        f.first_message = old_time - 100
        f.last_message = old_time
        f.total_messages = 5
        f.receiver_sources = ["1090"]
        f.save()

        new_time = old_time + 10  # well within the default 300s ttl
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=new_time, source="1090")
        data = {"icao_hex": "A8AE7F"}

        with p._db_lock:
            p._update_flight(data, msg)

        assert p._fallback.depth() == 0
        f2 = Flight(p._db)
        assert f2.load("A8AE7F") is True
        assert f2.flight_id == "same-flight-id"
        assert f2.total_messages == 6


# ---------------------------------------------------------------------------
# Out-of-order message guard (#1956) -- a message can arrive out of order
# for a given aircraft even after the receiver's own ordering fix, via
# cross-receiver skew (a 1090 and a 978 receiver, or redundant antennas,
# each publishing independently). last_message must only ever advance
# forward, never regress, or the *next* (correctly-ordered) message's
# gap/TTL check would see a bogus inflated gap computed against a
# wrongly-rolled-back last_message.
# ---------------------------------------------------------------------------

class TestOutOfOrderMessageGuard:
    def test_older_message_does_not_regress_last_message(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        t = 1_700_000_000.0
        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t, source="1090")
        msg2 = InboundMessage(
            raw="00" * 14, icao_hex="A8AE7F", received_at=t - 5, source="978",
        )

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg1)
            p._update_flight({"icao_hex": "A8AE7F"}, msg2)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.last_message == pytest.approx(t)
        assert f.total_messages == 2  # still counted, just doesn't advance last_message

    def test_older_message_does_not_cause_a_bogus_gap_archive_on_the_next_message(self):
        """The actual failure mode this guard exists for: without it, an
        out-of-order message rolls last_message back far enough that a
        perfectly ordinary follow-up message computes a gap that appears
        to exceed the TTL, force-archiving/splitting a flight that never
        actually ended."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        ttl = p._flight_ttl_seconds

        t = 1_700_000_000.0
        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t, source="1090")
        # Arrives out of order, old enough that regressing last_message to
        # it would blow the TTL on the next, perfectly ordinary message.
        msg2 = InboundMessage(
            raw="00" * 14, icao_hex="A8AE7F", received_at=t - ttl - 50, source="978",
        )
        msg3 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t + 50, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg1)
            after_msg1 = Flight(p._db)
            after_msg1.load("A8AE7F")
            first_flight_id = after_msg1.flight_id

            p._update_flight({"icao_hex": "A8AE7F"}, msg2)
            p._update_flight({"icao_hex": "A8AE7F"}, msg3)

        assert p._fallback.depth() == 0, "no flight should have been force-archived"
        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.flight_id == first_flight_id, "the flight must not have been split"
        assert f.total_messages == 3

    def test_new_flight_is_not_out_of_order_against_its_own_default_last_message(self):
        """A brand-new flight's last_message defaults to 0.0 -- the guard
        must not treat every first message as "older" than that sentinel."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.last_message == pytest.approx(1.0)

    def test_out_of_order_message_skips_the_map_udp_position_send(self):
        """A message under MAX_MESSAGE_LAG_SECONDS still must not visibly
        snap a currently-displayed aircraft's position backward on the map
        -- that gate only filters messages stale in absolute terms, not
        messages merely older than one already shown for this aircraft."""
        p, mock_redis = _make_processor()
        mock_sock = _enable_map_udp(p)
        mock_redis.evalsha.return_value = None

        t = time.time()
        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t, source="1090")
        msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t - 2, source="978")

        with p._db_lock:
            p._update_flight(
                {"icao_hex": "A8AE7F", "latitude": 1.0, "longitude": 2.0}, msg1,
            )
            mock_sock.reset_mock()
            p._update_flight(
                {"icao_hex": "A8AE7F", "latitude": 1.1, "longitude": 2.1}, msg2,
            )

        sent = [json.loads(c.args[0].decode("utf-8")) for c in mock_sock.sendto.call_args_list]
        assert not [s for s in sent if s["type"] == "position"]

    def test_out_of_order_message_still_stores_its_position_for_the_archive(self):
        """Historical accuracy is unaffected -- only the map's *live*
        representation and last_message/gap tracking are guarded. The
        position row is still persisted, sorted correctly on load by
        to_completed_flight()'s ORDER BY timestamp."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        t = 1_700_000_000.0
        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t, source="1090")
        msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=t - 5, source="978")

        with p._db_lock:
            p._update_flight(
                {"icao_hex": "A8AE7F", "latitude": 1.0, "longitude": 2.0}, msg1,
            )
            p._update_flight(
                {"icao_hex": "A8AE7F", "latitude": 0.9, "longitude": 1.9}, msg2,
            )

        f = Flight(p._db)
        f.load("A8AE7F", limit=False)
        assert [pos.timestamp for pos in f.positions] == [t - 5, t]


# ---------------------------------------------------------------------------
# receiver_sources accumulation + force_archive
# ---------------------------------------------------------------------------

class TestReceiverSourcesAccumulation:
    def test_accumulates_across_messages_with_different_sources(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=2.0, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg1)
            p._update_flight({"icao_hex": "A8AE7F"}, msg2)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.receiver_sources == ["EXTERNAL", "1090"]

    def test_dedupes_repeated_same_source(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")
        msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=2.0, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg1)
            p._update_flight({"icao_hex": "A8AE7F"}, msg2)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.receiver_sources == ["1090"]

    def test_not_only_set_on_first_message(self):
        """Regression guard: source used to be set only inside the
        `if not exists:` branch, so a flight created on EXTERNAL that later
        got picked up on 1090 never reflected the second source."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        p_db_lock_msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=2.0, source="978")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg1)
        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.receiver_sources == ["EXTERNAL"]

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, p_db_lock_msg2)
        f2 = Flight(p._db)
        f2.load("A8AE7F")
        assert f2.receiver_sources == ["EXTERNAL", "978"]


class TestConfirmAfterRepeatedSightings:
    """Pure-function tests for the #900 debounce helper, independent of
    Flight/SQLite -- TestSquawkConfirmation/TestIdentConfirmation below
    cover its integration into _update_flight."""

    def test_first_sighting_not_confirmed(self):
        pending, confirmed = _confirm_after_repeated_sightings(None, "7700", 100.0)
        assert confirmed is False
        assert pending == {"value": "7700", "sightings": [100.0]}

    def test_confirms_on_the_configured_count(self):
        pending, confirmed = None, False
        for i in range(_PARITY_ERROR_CONFIRM_COUNT):
            pending, confirmed = _confirm_after_repeated_sightings(pending, "7700", 100.0 + i)
        assert confirmed is True

    def test_not_confirmed_one_short_of_the_count(self):
        pending, confirmed = None, False
        for i in range(_PARITY_ERROR_CONFIRM_COUNT - 1):
            pending, confirmed = _confirm_after_repeated_sightings(pending, "7700", 100.0 + i)
        assert confirmed is False
        assert len(pending["sightings"]) == _PARITY_ERROR_CONFIRM_COUNT - 1

    def test_sightings_outside_window_are_pruned(self):
        pending = {"value": "7700", "sightings": [0.0, 1.0, 2.0, 3.0]}
        new_received_at = PARITY_ERROR_CONFIRM_WINDOW_SECONDS + 10
        pending, confirmed = _confirm_after_repeated_sightings(
            pending, "7700", new_received_at,
        )
        # All 4 prior sightings are now outside the trailing window --
        # only this new one remains, nowhere near the confirm threshold.
        assert pending["sightings"] == [new_received_at]
        assert confirmed is False

    def test_differing_value_resets_the_candidate(self):
        # Mirrors real usage: flight.pending_squawk/pending_ident is a
        # single slot, reassigned on every call -- a differing value
        # discards the previous candidate's progress rather than tracking
        # multiple candidates in parallel (range-boundary noise producing
        # two different fabricated values in a row still shouldn't confirm
        # either one quickly).
        pending, _ = _confirm_after_repeated_sightings(None, "7700", 0.0)
        pending, _ = _confirm_after_repeated_sightings(pending, "7700", 1.0)
        pending, confirmed = _confirm_after_repeated_sightings(pending, "7600", 2.0)
        assert pending == {"value": "7600", "sightings": [2.0]}
        assert confirmed is False


class TestSquawkConfirmation:
    """_update_flight's #900 two-tier squawk trust: verified source or an
    ordinary value trusts immediately; a reserved code from an unverified
    source needs _PARITY_ERROR_CONFIRM_COUNT sightings of the same value
    within PARITY_ERROR_CONFIRM_WINDOW_SECONDS."""

    def test_ordinary_squawk_from_unverified_source_trusts_immediately(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "1200", "verified": False}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.squawk == "1200"
        assert f.pending_squawk is None

    def test_reserved_squawk_from_verified_source_trusts_immediately(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "7700", "verified": True}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.squawk == "7700"

    def test_reserved_squawk_from_unverified_source_requires_confirmation(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        for i in range(_PARITY_ERROR_CONFIRM_COUNT - 1):
            msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=float(i), source="1090")
            with p._db_lock:
                p._update_flight({"icao_hex": "A8AE7F", "squawk": "7700", "verified": False}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.squawk == ""
        assert f.pending_squawk["value"] == "7700"
        assert len(f.pending_squawk["sightings"]) == _PARITY_ERROR_CONFIRM_COUNT - 1

        msg = InboundMessage(
            raw="00" * 14, icao_hex="A8AE7F",
            received_at=float(_PARITY_ERROR_CONFIRM_COUNT - 1), source="1090",
        )
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "7700", "verified": False}, msg)

        f2 = Flight(p._db)
        f2.load("A8AE7F")
        assert f2.squawk == "7700"
        assert f2.pending_squawk is None

    def test_sightings_outside_window_never_confirm(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        # Same reserved value, but each sighting is spaced further apart
        # than the confirmation window -- every call effectively restarts
        # the count at 1.
        for i in range(_PARITY_ERROR_CONFIRM_COUNT + 5):
            t = i * (PARITY_ERROR_CONFIRM_WINDOW_SECONDS + 1)
            msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=float(t), source="1090")
            with p._db_lock:
                p._update_flight({"icao_hex": "A8AE7F", "squawk": "7700", "verified": False}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.squawk == ""

    def test_alternating_reserved_values_never_confirm(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        values = ["7700", "7600"] * _PARITY_ERROR_CONFIRM_COUNT

        for i, value in enumerate(values):
            msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=float(i), source="1090")
            with p._db_lock:
                p._update_flight({"icao_hex": "A8AE7F", "squawk": value, "verified": False}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.squawk == ""

    def test_pending_state_does_not_block_a_later_ordinary_squawk(self):
        # An in-progress (unconfirmed) reserved-squawk candidate must not
        # itself count as "already set" -- flight.squawk is still "",
        # so a later ordinary reading should still commit immediately.
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")
        msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=2.0, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "7700", "verified": False}, msg1)
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "2646", "verified": False}, msg2)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.squawk == "2646"


class TestIdentConfirmation:
    """_update_flight's #900 ident extension: verified source (DF17/18)
    trusts immediately; unverified source (DF20/21 Comm-B BDS 2,0) needs
    repeated-sighting confirmation, but for every value -- there's no
    "safe" ident subset the way ordinary squawks are. Since #1915, ident
    uses its own IDENT_CONFIRM_COUNT/IDENT_CONFIRM_WINDOW_SECONDS
    (2 sightings, effectively unbounded within one flight), deliberately
    more lenient than squawk's _PARITY_ERROR_CONFIRM_COUNT/
    PARITY_ERROR_CONFIRM_WINDOW_SECONDS -- see TestSquawkConfirmation
    above, which is unaffected and still exercises the original values."""

    def test_verified_ident_trusts_immediately(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "ident": "DAL123", "verified": True}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.ident == "DAL123"
        assert f.pending_ident is None

    def test_unverified_ident_requires_confirmation(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        for i in range(IDENT_CONFIRM_COUNT - 1):
            msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=float(i), source="1090")
            with p._db_lock:
                p._update_flight({"icao_hex": "A8AE7F", "ident": "N30GD", "verified": False}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.ident == ""
        assert f.pending_ident["value"] == "N30GD"

        msg = InboundMessage(
            raw="00" * 14, icao_hex="A8AE7F",
            received_at=float(IDENT_CONFIRM_COUNT - 1), source="1090",
        )
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "ident": "N30GD", "verified": False}, msg)

        f2 = Flight(p._db)
        f2.load("A8AE7F")
        assert f2.ident == "N30GD"
        assert f2.pending_ident is None

    def test_alternating_unverified_idents_never_confirm(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        values = ["N30GD", "ABCDEF"] * IDENT_CONFIRM_COUNT

        for i, value in enumerate(values):
            msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=float(i), source="1090")
            with p._db_lock:
                p._update_flight({"icao_hex": "A8AE7F", "ident": value, "verified": False}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.ident == ""

    def test_sparse_non_clustered_sightings_still_confirm(self):
        """#1915's real-world motivating case: interrogation-driven DF20/21
        Comm-B replies, spaced minutes apart -- far outside the old shared
        30-second squawk window (PARITY_ERROR_CONFIRM_WINDOW_SECONDS),
        which would never have confirmed this. IDENT_CONFIRM_WINDOW_SECONDS
        is effectively unbounded within one flight, so 2 sightings any
        distance apart (short of a full flight's duration) still confirm."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        assert PARITY_ERROR_CONFIRM_WINDOW_SECONDS < 60 * 5  # sanity: the old window really is this tight
        first_at = 0.0
        second_at = 60.0 * 5  # 5 minutes later -- would never confirm under squawk's window

        msg1 = InboundMessage(raw="00" * 14, icao_hex="AE4DDD", received_at=first_at, source="1090")
        with p._db_lock:
            p._update_flight({"icao_hex": "AE4DDD", "ident": "SAM087", "verified": False}, msg1)

        f = Flight(p._db)
        f.load("AE4DDD")
        assert f.ident == ""
        assert f.pending_ident["value"] == "SAM087"

        msg2 = InboundMessage(raw="00" * 14, icao_hex="AE4DDD", received_at=second_at, source="1090")
        with p._db_lock:
            p._update_flight({"icao_hex": "AE4DDD", "ident": "SAM087", "verified": False}, msg2)

        f2 = Flight(p._db)
        f2.load("AE4DDD")
        assert f2.ident == "SAM087"
        assert f2.pending_ident is None

    def test_sightings_outside_ident_window_never_confirm(self):
        """The ident window is wide, not infinite -- two sightings further
        apart than IDENT_CONFIRM_WINDOW_SECONDS itself still don't confirm,
        confirming this is a real (very large) window, not a bypass."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        msg1 = InboundMessage(raw="00" * 14, icao_hex="AE4DDD", received_at=0.0, source="1090")
        msg2 = InboundMessage(
            raw="00" * 14, icao_hex="AE4DDD",
            received_at=float(IDENT_CONFIRM_WINDOW_SECONDS + 1), source="1090",
        )
        with p._db_lock:
            p._update_flight({"icao_hex": "AE4DDD", "ident": "SAM087", "verified": False}, msg1)
            p._update_flight({"icao_hex": "AE4DDD", "ident": "SAM087", "verified": False}, msg2)

        f = Flight(p._db)
        f.load("AE4DDD")
        assert f.ident == ""
        assert f.pending_ident["value"] == "SAM087"
        assert len(f.pending_ident["sightings"]) == 1


class TestForceArchiveFromRules:
    def test_set_when_matched_rule_has_force_archive(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        p._rules_engine.evaluate.return_value = [
            {"identifier": "rule1", "name": "", "description": "", "force_archive": True, "conditions": []},
        ]

        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.force_archive is True
        assert f.matched_rules == ["rule1"]

    def test_not_set_when_matched_rule_lacks_force_archive(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        p._rules_engine.evaluate.return_value = [
            {"identifier": "rule1", "name": "", "description": "", "force_archive": False, "conditions": []},
        ]

        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.force_archive is False

    def test_sticky_once_set_stays_set(self):
        """A later message with no matching rules must not clear a
        force_archive already set by an earlier match — only one persist-
        worthy match ever needs to have happened for the flight."""
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None

        p._rules_engine.evaluate.return_value = [
            {"identifier": "rule1", "name": "", "description": "", "force_archive": True, "conditions": []},
        ]
        msg1 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="EXTERNAL")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg1)

        # Second message: rule already in matched_rules, so evaluate()
        # would naturally skip it in the real engine — simulate that here.
        p._rules_engine.evaluate.return_value = []
        msg2 = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=2.0, source="EXTERNAL")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg2)

        f = Flight(p._db)
        f.load("A8AE7F")
        assert f.force_archive is True


# ---------------------------------------------------------------------------
# Flight ID assigned at creation, not archive time
# ---------------------------------------------------------------------------

class TestFlightIdStability:
    def test_persists_across_save_and_reload(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "abc-123"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        f2 = Flight(db)
        f2.load("A8AE7F")
        assert f2.flight_id == "abc-123"

    def test_to_completed_flight_reuses_flight_id(self):
        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "abc-123"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        # A duplicate archive attempt (e.g. a crash between the archive
        # commit and the active-store delete) reuses the same _id, landing
        # as an idempotent overwrite of the same S3 object rather than a
        # duplicate record.
        cf1 = f.to_completed_flight()
        cf2 = f.to_completed_flight()
        assert cf1.id == "abc-123"
        assert cf2.id == "abc-123"


# ---------------------------------------------------------------------------
# message_clock gates eviction, not wall-clock time
# ---------------------------------------------------------------------------

class TestMessageClockGatesEviction:
    def test_does_not_evict_ahead_of_message_clock(self):
        p, _ = _make_processor()
        ttl = p._flight_ttl_seconds

        last_message = time.time() - 600  # 10 minutes old by wall-clock

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = last_message - 10
        f.last_message = last_message
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        # Backlog replay has only reached 100s past this flight's last
        # message so far — well within the ttl window, even though real
        # wall-clock time has moved on much further.
        p._message_clock = last_message + 100
        p._evict_stale()
        f2 = Flight(p._db)
        assert f2.load("A8AE7F") is True  # not evicted

        # Once message_clock actually catches up past the ttl window, the
        # normal eviction outcome applies.
        p._message_clock = last_message + ttl + 1
        p._evict_stale()
        f3 = Flight(p._db)
        assert f3.load("A8AE7F") is False  # now evicted


# ---------------------------------------------------------------------------
# SIGUSR1 decommission sequence: force-evict-all, indefinite fallback drain
# wait, dead-letter logging, and ordinary-shutdown non-interference.
# ---------------------------------------------------------------------------

class TestForceEvictAll:
    def _fresh_flight(self, p, icao_hex="A8AE7F") -> None:
        """A flight with last_message == message_clock -- as fresh as
        possible, so the ordinary TTL-gated sweep would never evict it."""
        f = Flight(p._db)
        f.icao_hex = icao_hex
        f.flight_id = f"fid-{icao_hex}"
        f.first_message = p._message_clock - 10
        f.last_message = p._message_clock
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

    def test_force_evict_all_evicts_flights_the_ttl_check_would_not(self):
        p, _ = _make_processor()
        self._fresh_flight(p)

        # Sanity: the ordinary TTL-gated sweep leaves this flight alone.
        p._evict_stale()
        assert Flight(p._db).load("A8AE7F") is True

        p._force_evict_all()

        assert Flight(p._db).load("A8AE7F") is False
        assert p._fallback.depth() == 1  # archived via the normal path (not connected -> falls back)

    def test_force_evict_all_evicts_every_active_flight(self):
        p, _ = _make_processor()
        self._fresh_flight(p, "A8AE7F")
        self._fresh_flight(p, "A00001")

        p._force_evict_all()

        assert Flight(p._db).load("A8AE7F") is False
        assert Flight(p._db).load("A00001") is False
        assert p._fallback.depth() == 2

    def test_force_evict_all_is_a_no_op_when_nothing_active(self):
        p, _ = _make_processor()
        p._force_evict_all()
        assert p._fallback.depth() == 0


class TestEvictionLoopDecommissionDispatch:
    """_eviction_loop() must check the force-evict event each pass and
    dispatch to _decommission() instead of adding a second, competing
    thread."""

    def test_eviction_loop_dispatches_to_decommission_when_force_evict_set(self):
        p, _ = _make_processor()
        p._force_evict.set()

        with patch("message_processor.main.time.sleep"), \
             patch.object(p, "_decommission") as mock_decommission, \
             patch.object(p, "_evict_stale") as mock_evict_stale:
            p._eviction_loop()

        mock_decommission.assert_called_once()
        mock_evict_stale.assert_not_called()

    def test_eviction_loop_runs_normal_sweep_when_not_set(self):
        p, _ = _make_processor()

        def fake_sleep(_seconds):
            p._shutdown.set()

        with patch("message_processor.main.time.sleep", side_effect=fake_sleep), \
             patch.object(p, "_decommission") as mock_decommission, \
             patch.object(p, "_evict_stale") as mock_evict_stale:
            p._eviction_loop()

        mock_decommission.assert_not_called()
        mock_evict_stale.assert_called_once()


class TestDecommission:
    def test_decommission_force_evicts_then_shuts_down(self):
        p, _ = _make_processor()

        with patch.object(p, "_force_evict_all") as mock_force_evict_all, \
             patch.object(p, "shutdown") as mock_shutdown:
            p._decommission()

        mock_force_evict_all.assert_called_once()
        mock_shutdown.assert_called_once()

    def test_decommission_blocks_until_retryable_fallback_queue_drains(self):
        """Must poll self._fallback.depth() (the retryable queue) and only
        proceed once it reaches 0 -- simulated here by having the queue
        drain out-of-band (as the telemetry loop's own periodic drain
        would) during the mocked sleep."""
        p, _ = _make_processor()
        p._fallback.put('{"_id": "a"}')
        assert p._fallback.depth() == 1

        sleep_calls = []

        def fake_sleep(seconds):
            sleep_calls.append(seconds)
            p._fallback.drain(lambda payload: None)

        with patch("message_processor.main.time.sleep", side_effect=fake_sleep), \
             patch.object(p, "_force_evict_all"), \
             patch.object(p, "shutdown") as mock_shutdown:
            p._decommission()

        assert len(sleep_calls) == 1  # blocked exactly once, then proceeded
        assert p._fallback.depth() == 0
        mock_shutdown.assert_called_once()

    def test_decommission_does_not_wait_on_dead_letter_depth(self):
        """A nonzero dead_letter_depth() must never block the drain wait --
        only the retryable depth() gates progress."""
        p, _ = _make_processor()
        assert p._fallback.depth() == 0

        with patch.object(p, "_force_evict_all"), \
             patch.object(p._fallback, "dead_letter_depth", return_value=3), \
             patch("message_processor.main.time.sleep") as mock_sleep, \
             patch.object(p, "shutdown") as mock_shutdown:
            p._decommission()

        mock_sleep.assert_not_called()  # retryable depth was already 0 -- no waiting at all
        mock_shutdown.assert_called_once()

    def test_decommission_logs_dead_letter_depth_at_high_severity_when_nonzero(self, caplog):
        p, _ = _make_processor()

        with patch.object(p, "_force_evict_all"), \
             patch.object(p._fallback, "dead_letter_depth", return_value=3), \
             patch("message_processor.main.time.sleep"), \
             patch.object(p, "shutdown"), \
             caplog.at_level(logging.CRITICAL, logger="message_processor.main"):
            p._decommission()

        assert any(
            "3" in record.getMessage() and "dead" in record.getMessage().lower()
            for record in caplog.records
        )

    def test_decommission_does_not_log_dead_letter_warning_when_zero(self, caplog):
        p, _ = _make_processor()

        with patch.object(p, "_force_evict_all"), \
             patch("message_processor.main.time.sleep"), \
             patch.object(p, "shutdown"), \
             caplog.at_level(logging.CRITICAL, logger="message_processor.main"):
            p._decommission()

        assert not any("dead" in record.getMessage().lower() for record in caplog.records)


class TestShutdownUnchangedForOrdinaryTermination:
    """SIGTERM/SIGINT must keep meaning 'restart, resume from disk' exactly
    as before -- shutdown() itself must never force-evict/archive anything,
    regardless of how the SIGUSR1 decommission path now reuses it."""

    def test_shutdown_does_not_evict_or_archive_active_flights(self):
        p, _ = _make_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = p._message_clock - 10
        f.last_message = p._message_clock
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        with patch.object(p, "_archive") as mock_archive, \
             patch.object(p, "_force_evict_all") as mock_force_evict_all:
            p.shutdown()

        mock_archive.assert_not_called()
        mock_force_evict_all.assert_not_called()
        assert p._fallback.depth() == 0

    def test_shutdown_stops_consuming_directly_on_main_thread(self):
        """Called from the main thread (as the SIGTERM/SIGINT handler
        does), a direct call is safe -- must not go through
        add_callback_threadsafe."""
        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection

        p.shutdown()

        mock_channel.stop_consuming.assert_called_once()
        mock_connection.add_callback_threadsafe.assert_not_called()

    def test_shutdown_schedules_stop_consuming_via_callback_from_other_thread(self):
        """Called from the eviction thread (as the SIGUSR1 decommission
        path does), self._rmq_channel must only be touched via
        add_callback_threadsafe, matching every other cross-thread
        RabbitMQ touch in this module (_archive()/_drain_fallback())."""
        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection

        errors = []

        def run():
            try:
                p.shutdown()
            except Exception as exc:  # pragma: no cover -- surfaced via errors below
                errors.append(exc)

        t = threading.Thread(target=run)
        t.start()
        t.join(timeout=5)

        assert not errors
        mock_channel.stop_consuming.assert_not_called()
        mock_connection.add_callback_threadsafe.assert_called_once_with(mock_channel.stop_consuming)


class TestActiveFlightSnapshots:
    def _save_flight(self, p, icao_hex: str = "A8AE7F") -> None:
        f = Flight(p._db)
        f.icao_hex = icao_hex
        f.flight_id = "fid-1"
        f.first_message = p._message_clock - 10
        f.last_message = p._message_clock
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

    def _snapshot_count(self, data_dir: str) -> int:
        db = sqlite3.connect(os.path.join(data_dir, "active_flights.db"))
        try:
            return db.execute("SELECT COUNT(*) FROM flights").fetchone()[0]
        finally:
            db.close()

    def _active_hexes(self, p) -> list[str]:
        return [r[0] for r in p._db.execute("SELECT icao_hex FROM flights ORDER BY icao_hex")]

    def test_snapshot_waits_for_interval(self):
        data_dir = tempfile.mkdtemp()
        p, _ = _make_processor(data_dir=data_dir)
        self._save_flight(p)

        p._snapshot_if_due()
        assert not os.path.exists(os.path.join(data_dir, "active_flights.db"))

        p._last_db_snapshot -= _DB_SNAPSHOT_INTERVAL_SECONDS
        p._snapshot_if_due()
        assert self._snapshot_count(data_dir) == 1

    def test_snapshot_interval_is_five_minutes(self):
        assert _DB_SNAPSHOT_INTERVAL_SECONDS == 300

    def test_close_store_snapshots_updates_made_since_last_interval(self):
        data_dir = tempfile.mkdtemp()
        p, _ = _make_processor(data_dir=data_dir)
        self._save_flight(p)

        p.shutdown()
        p.close_store()

        assert self._snapshot_count(data_dir) == 1
        leftovers = [n for n in os.listdir(data_dir) if n.startswith("active_flights.db") and n != "active_flights.db"]
        assert leftovers == []

    def test_restart_restores_graceful_snapshot(self):
        data_dir = tempfile.mkdtemp()
        p, _ = _make_processor(data_dir=data_dir)
        self._save_flight(p)
        self._save_flight(p, "4CA123")
        p.close_store()

        recovered, _ = _make_processor(data_dir=data_dir)
        assert self._active_hexes(recovered) == ["4CA123", "A8AE7F"]

    def test_hard_kill_loses_only_updates_since_last_snapshot(self):
        data_dir = tempfile.mkdtemp()
        p, _ = _make_processor(data_dir=data_dir)
        self._save_flight(p)
        p._last_db_snapshot -= _DB_SNAPSHOT_INTERVAL_SECONDS
        p._snapshot_if_due()

        self._save_flight(p, "4CA123")
        p._db.close()

        recovered, _ = _make_processor(data_dir=data_dir)
        assert self._active_hexes(recovered) == ["A8AE7F"]

    def test_corrupt_snapshot_starts_empty(self):
        data_dir = tempfile.mkdtemp()
        with open(os.path.join(data_dir, "active_flights.db"), "wb") as fh:
            fh.write(b"not a sqlite database" * 100)

        p, _ = _make_processor(data_dir=data_dir)

        assert self._active_hexes(p) == []
        self._save_flight(p)
        p.close_store()
        assert self._snapshot_count(data_dir) == 1

    def test_failed_snapshot_keeps_previous_snapshot_and_does_not_raise(self):
        data_dir = tempfile.mkdtemp()
        p, _ = _make_processor(data_dir=data_dir)
        self._save_flight(p)
        p._write_snapshot()

        self._save_flight(p, "4CA123")
        with patch("message_processor.main.os.replace", side_effect=OSError("disk full")):
            p._write_snapshot()

        assert self._snapshot_count(data_dir) == 1

    def test_restore_discards_stale_wal_files(self):
        data_dir = tempfile.mkdtemp()
        path = os.path.join(data_dir, "active_flights.db")
        db = sqlite3.connect(path)
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(_SCHEMA)
        db.commit()
        db.close()
        for suffix in ("-wal", "-shm"):
            with open(path + suffix, "wb") as fh:
                fh.write(b"stale")

        _make_processor(data_dir=data_dir)

        assert not os.path.exists(path + "-wal")
        assert not os.path.exists(path + "-shm")

    def test_main_closes_store_when_start_exits(self):
        cfg = _minimal_config()
        cfg["message_processor_id"] = "7"
        with patch("message_processor.main.load_config", return_value=cfg), \
             patch("message_processor.main.MessageProcessor") as MockProcessor, \
             patch("message_processor.main.signal.signal"):
            mock_processor = MockProcessor.return_value
            mock_processor.start.side_effect = SystemExit(0)
            with pytest.raises(SystemExit):
                processor_main()

        mock_processor.close_store.assert_called_once()


class TestMainRegistersSigusr1Handler:
    def test_sigusr1_handler_sets_force_evict_event_only(self):
        """The signal handler itself must do nothing but flag the event --
        the actual force-evict/drain/shutdown sequence runs on the
        eviction thread (see MessageProcessor._eviction_loop/_decommission),
        never inline in signal-handler context."""
        cfg = _minimal_config()
        cfg["message_processor_id"] = "7"
        with patch("message_processor.main.load_config", return_value=cfg), \
             patch("message_processor.main.MessageProcessor") as MockProcessor, \
             patch("message_processor.main.signal.signal") as mock_signal:
            mock_processor = MockProcessor.return_value
            mock_processor._force_evict = threading.Event()
            processor_main()

        registered = {call.args[0]: call.args[1] for call in mock_signal.call_args_list}
        assert signal.SIGUSR1 in registered
        assert signal.SIGTERM in registered
        assert signal.SIGINT in registered

        assert not mock_processor._force_evict.is_set()
        registered[signal.SIGUSR1](signal.SIGUSR1, None)
        assert mock_processor._force_evict.is_set()

        # The handler must not itself call shutdown() or exit -- that's
        # the eviction thread's job once it notices the event.
        mock_processor.shutdown.assert_not_called()


# ---------------------------------------------------------------------------
# MQTT rule-notification flood guard
# ---------------------------------------------------------------------------

class TestMqttLagGuard:
    def _make_flight(self, p) -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        return f

    def test_suppresses_backlogged_message_notification(self, caplog):
        p, _ = _make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        f = self._make_flight(p)

        old_received_at = time.time() - 3600  # an hour old — backlog replay
        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            p._publish_rule_notification(f, {"identifier": "rule_a"}, old_received_at)

        mock_mqtt.publish.assert_not_called()
        assert "rule_a" in caplog.text
        assert "A8AE7F" in caplog.text

    def test_publishes_recent_message_notification(self):
        p, _ = _make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        f = self._make_flight(p)

        recent_received_at = time.time() - 1
        p._publish_rule_notification(f, {"identifier": "rule_a"}, recent_received_at)
        mock_mqtt.publish.assert_called_once()

    def test_notification_carries_origin_destination_as_airport_objects(self):
        """A rule match on a flight with a resolved route publishes
        origin/destination as full airport objects (AirportInfo shape),
        not bare ICAO code strings."""
        p, _ = _make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        f = self._make_flight(p)
        f.origin = {"icao_code": "KJFK", "name": "John F Kennedy Intl"}
        f.destination = {"icao_code": "KATL", "name": "Hartsfield-Jackson"}
        f.save()

        recent_received_at = time.time() - 1
        p._publish_rule_notification(f, {"identifier": "rule_a"}, recent_received_at)

        mock_mqtt.publish.assert_called_once()
        topic, payload = mock_mqtt.publish.call_args.args[:2]
        notification = json.loads(payload)
        assert notification["origin"] == {"icao_code": "KJFK", "name": "John F Kennedy Intl"}
        assert notification["destination"] == {"icao_code": "KATL", "name": "Hartsfield-Jackson"}

    def test_notification_omits_origin_destination_when_route_unresolved(self):
        """A flight with no resolved route omits both fields entirely,
        rather than publishing them as null."""
        p, _ = _make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        f = self._make_flight(p)
        assert f.origin is None
        assert f.destination is None

        recent_received_at = time.time() - 1
        p._publish_rule_notification(f, {"identifier": "rule_a"}, recent_received_at)

        mock_mqtt.publish.assert_called_once()
        topic, payload = mock_mqtt.publish.call_args.args[:2]
        notification = json.loads(payload)
        assert "origin" not in notification
        assert "destination" not in notification


# ---------------------------------------------------------------------------
# MQTT rule-notification payload: force_archive omitted when false
# ---------------------------------------------------------------------------

class TestRuleNotificationForceArchive:
    def _make_flight(self, p, force_archive: bool) -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.force_archive = force_archive
        f.save()
        return f

    def test_omits_force_archive_when_false(self):
        p, _ = _make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        f = self._make_flight(p, force_archive=False)

        p._publish_rule_notification(f, {"identifier": "rule_a"}, time.time())

        mock_mqtt.publish.assert_called_once()
        _, payload = mock_mqtt.publish.call_args.args
        notification = json.loads(payload)
        assert "force_archive" not in notification

    def test_includes_force_archive_when_true(self):
        p, _ = _make_processor()
        mock_mqtt = MagicMock()
        p._mqtt = mock_mqtt
        p._mqtt_connected = True
        f = self._make_flight(p, force_archive=True)

        p._publish_rule_notification(f, {"identifier": "rule_a"}, time.time())

        mock_mqtt.publish.assert_called_once()
        _, payload = mock_mqtt.publish.call_args.args
        notification = json.loads(payload)
        assert notification["force_archive"] is True


# ---------------------------------------------------------------------------
# flight_ttl_seconds: shared Redis config
# ---------------------------------------------------------------------------

class TestFlightTtlLoad:
    def test_defaults_to_300_when_unset(self):
        p, mock_redis = _make_processor()
        mock_redis.get.return_value = None
        p._load_flight_ttl_seconds()
        assert p._flight_ttl_seconds == 300

    def test_loads_from_redis_value(self):
        p, mock_redis = _make_processor()
        mock_redis.get.return_value = "600"
        p._load_flight_ttl_seconds()
        assert p._flight_ttl_seconds == 600

    def test_keeps_default_on_redis_error(self):
        p, mock_redis = _make_processor()
        mock_redis.get.side_effect = ConnectionError("redis down")
        p._load_flight_ttl_seconds()
        assert p._flight_ttl_seconds == 300

    def test_gap_check_uses_loaded_value_not_config(self):
        """The per-message gap check must read the cached attribute —
        config no longer carries flight_ttl_seconds at all."""
        p, mock_redis = _make_processor()
        mock_redis.get.return_value = "10"
        mock_redis.evalsha.return_value = None
        p._load_flight_ttl_seconds()
        assert "flight_ttl_seconds" not in p._cfg

        old_time = 1_700_000_000.0
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "old-flight-id"
        f.first_message = old_time
        f.last_message = old_time
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        # Gap of 20s exceeds the refreshed 10s ttl, so this should split.
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=old_time + 20, source="1090")
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)

        f2 = Flight(p._db)
        f2.load("A8AE7F")
        assert f2.flight_id != "old-flight-id"


# ---------------------------------------------------------------------------
# Map UDP publisher -- fire-and-forget position/metadata feed toward
# the future map component (not yet built).
# ---------------------------------------------------------------------------

def _enable_map_udp(p: MessageProcessor) -> MagicMock:
    """Swap in a _MapUdpPublisher backed by a mocked socket, bypassing the
    real socket.socket() call that MAP_UDP_HOST being set would normally
    trigger -- gives tests a controllable, inspectable sendto() without
    binding a real UDP socket."""
    publisher = _MapUdpPublisher("127.0.0.1", 9999)
    mock_sock = MagicMock()
    publisher._sock = mock_sock
    p._map_udp = publisher
    return mock_sock


def _sent_payload(mock_sock: MagicMock) -> dict:
    body, addr = mock_sock.sendto.call_args.args
    assert addr == ("127.0.0.1", 9999)
    return json.loads(body.decode("utf-8"))


class TestMapUdpPublisherConstruction:
    def test_disabled_when_host_blank(self):
        publisher = _MapUdpPublisher("", 0)
        assert publisher.enabled is False

    def test_enabled_when_host_set(self):
        publisher = _MapUdpPublisher("127.0.0.1", 9999)
        assert publisher.enabled is True
        publisher.close()

    def test_send_is_a_no_op_when_disabled(self):
        publisher = _MapUdpPublisher("", 0)
        # Must not raise even though there's no socket at all.
        publisher.send({"type": "position"})

    def test_send_swallows_oserror_from_sendto(self, caplog):
        publisher = _MapUdpPublisher("127.0.0.1", 9999)
        mock_sock = MagicMock()
        mock_sock.sendto.side_effect = OSError("network unreachable")
        publisher._sock = mock_sock
        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            publisher.send({"type": "position"})  # must not raise
        assert "network unreachable" in caplog.text

    def test_logs_info_when_enabled(self, caplog):
        with caplog.at_level(logging.INFO, logger="message_processor"):
            publisher = _MapUdpPublisher("127.0.0.1", 9999)
        publisher.close()
        assert any(
            r.levelno == logging.INFO and "127.0.0.1" in r.message and "9999" in r.message
            for r in caplog.records
        )

    def test_logs_info_when_disabled(self, caplog):
        with caplog.at_level(logging.INFO, logger="message_processor"):
            _MapUdpPublisher("", 0)
        assert any(
            r.levelno == logging.INFO and "disabled" in r.message.lower()
            for r in caplog.records
        )

    def test_warns_when_host_set_but_port_missing(self, caplog):
        with caplog.at_level(logging.WARNING, logger="message_processor"):
            _MapUdpPublisher("map.example.com", 0)
        assert any(r.levelno == logging.WARNING for r in caplog.records)
        assert "MAP_UDP_PORT" in caplog.text

    def test_warns_when_port_set_but_host_missing(self, caplog):
        with caplog.at_level(logging.WARNING, logger="message_processor"):
            _MapUdpPublisher("", 9999)
        assert any(r.levelno == logging.WARNING for r in caplog.records)
        assert "MAP_UDP_HOST" in caplog.text

    def test_no_warning_when_both_set(self, caplog):
        with caplog.at_level(logging.WARNING, logger="message_processor"):
            publisher = _MapUdpPublisher("127.0.0.1", 9999)
        publisher.close()
        assert not any(r.levelno == logging.WARNING for r in caplog.records)

    def test_no_warning_when_neither_set(self, caplog):
        with caplog.at_level(logging.WARNING, logger="message_processor"):
            _MapUdpPublisher("", 0)
        assert not any(r.levelno == logging.WARNING for r in caplog.records)


class TestMapUdpSendFailureEscalation:
    """First send() failure of an outage is a WARNING; repeats of the same
    outage drop to DEBUG so a persistent outage doesn't flood the log. A
    successful send in between resets the flag, so a transient outage that
    recovers and later recurs warns again."""

    def _publisher_with_failing_socket(self) -> tuple[_MapUdpPublisher, MagicMock]:
        publisher = _MapUdpPublisher("127.0.0.1", 9999)
        mock_sock = MagicMock()
        publisher._sock = mock_sock
        return publisher, mock_sock

    def test_first_failure_is_warning(self, caplog):
        publisher, mock_sock = self._publisher_with_failing_socket()
        mock_sock.sendto.side_effect = OSError("network unreachable")

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            publisher.send({"type": "position"})

        send_records = [r for r in caplog.records if "Map UDP send failed" in r.message]
        assert len(send_records) == 1
        assert send_records[0].levelno == logging.WARNING

    def test_repeated_failures_drop_to_debug(self, caplog):
        publisher, mock_sock = self._publisher_with_failing_socket()
        mock_sock.sendto.side_effect = OSError("network unreachable")

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            publisher.send({"type": "position"})
            publisher.send({"type": "position"})
            publisher.send({"type": "position"})

        send_records = [r for r in caplog.records if "Map UDP send failed" in r.message]
        assert len(send_records) == 3
        assert send_records[0].levelno == logging.WARNING
        assert send_records[1].levelno == logging.DEBUG
        assert send_records[2].levelno == logging.DEBUG

    def test_recovery_then_new_outage_warns_again(self, caplog):
        publisher, mock_sock = self._publisher_with_failing_socket()

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            mock_sock.sendto.side_effect = OSError("network unreachable")
            publisher.send({"type": "position"})  # first failure -> WARNING

            mock_sock.sendto.side_effect = None  # recovers
            publisher.send({"type": "position"})  # success resets the flag

            mock_sock.sendto.side_effect = OSError("network unreachable")
            publisher.send({"type": "position"})  # new outage -> WARNING again

        send_records = [r for r in caplog.records if "Map UDP send failed" in r.message]
        assert len(send_records) == 2
        assert send_records[0].levelno == logging.WARNING
        assert send_records[1].levelno == logging.WARNING


class TestMapUdpDisabledByDefault:
    """MAP_UDP_HOST/MAP_UDP_PORT unset -- _minimal_config() carries no
    map_udp block at all, matching an operator who never set the env vars."""

    def test_no_socket_created(self):
        p, _ = _make_processor()
        assert p._map_udp.enabled is False

    def test_publish_map_position_is_a_no_op(self):
        p, _ = _make_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        # Must not raise, and must not even construct a socket send.
        p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, time.time())

    def test_maybe_publish_map_metadata_is_a_no_op(self):
        p, _ = _make_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._maybe_publish_map_metadata(f, time.time())
        assert f.map_metadata_hash is None

    def test_config_defaults_disable_the_feature(self):
        """load_config()'s own map_udp_config() default -- host blank, port
        0 -- must produce a disabled publisher (not just an absent key, as
        the two tests above cover)."""
        p, _ = _make_processor(_minimal_config() | {"map_udp": {"host": "", "port": 0}})
        assert p._map_udp.enabled is False


def _make_map_flight(p, icao_hex: str = "A8AE7F") -> Flight:
    f = Flight(p._db)
    f.icao_hex = icao_hex
    f.flight_id = "fid-1"
    f.first_message = 1757000000.0
    f.last_message = 1757000000.0
    f.total_messages = 1
    f.receiver_sources = ["1090"]
    f.save()
    return f


class TestMapUdpPosition:
    def _make_flight(self, p) -> Flight:
        return _make_map_flight(p)

    def test_payload_shape_matches_spec_exactly(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)
        data = {
            "icao_hex": "A8AE7F",
            "latitude": 33.9425,
            "longitude": -118.408,
            "altitude": 350,
            "velocity": 450,
            "heading": 271.4,
            "vertical_speed": -1200,
        }

        # A fixed message timestamp, not "now" -- so it must be paired with
        # a matching time.time() at emit time, or the staleness guard
        # (MAX_MESSAGE_LAG_SECONDS) would suppress it as backlog replay.
        with patch("message_processor.main.time.time", return_value=1757000000.0):
            p._publish_map_position(f, data, 1757000000.0)

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        assert payload == {
            "type": "position",
            "icao_hex": "A8AE7F",
            "ts": 1757000000.0,
            "processor_id": "0",
            "lat": 33.9425,
            "lon": -118.408,
            "alt": 350,
            "velocity": 450,
            "hdg": 271.4,
            "vs": -1200,
        }

    def test_absent_fields_are_omitted_not_null(self):
        """A message carrying only a bare position (no altitude/velocity/
        heading/vertical_speed) must not include those keys at all."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)
        data = {"icao_hex": "A8AE7F", "latitude": 33.9425, "longitude": -118.408}

        with patch("message_processor.main.time.time", return_value=1757000000.0):
            p._publish_map_position(f, data, 1757000000.0)

        payload = _sent_payload(mock_sock)
        assert payload == {
            "type": "position",
            "icao_hex": "A8AE7F",
            "ts": 1757000000.0,
            "processor_id": "0",
            "lat": 33.9425,
            "lon": -118.408,
        }
        for absent in ("alt", "velocity", "hdg", "vs"):
            assert absent not in payload

    def test_suppressed_when_message_older_than_max_lag(self, caplog):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)
        old_received_at = time.time() - (MAX_MESSAGE_LAG_SECONDS + 60)

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, old_received_at)

        mock_sock.sendto.assert_not_called()
        assert "A8AE7F" in caplog.text

    def test_sent_when_message_recent(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)

        p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, time.time() - 1)

        mock_sock.sendto.assert_called_once()

    def test_send_failure_does_not_propagate(self):
        """A send failure (unreachable/misconfigured MAP_UDP_HOST) must
        never raise into the caller -- the main processing path continues
        regardless."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        mock_sock.sendto.side_effect = OSError("network unreachable")
        f = self._make_flight(p)

        # Must not raise.
        p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, time.time())

    def test_every_processed_message_sends_exactly_one_position(self):
        """End-to-end via _update_flight -- the real per-message pipeline
        entry point -- rather than calling _publish_map_position directly,
        confirming the hook is actually wired into the hot path. A brand-new
        flight's first message also triggers a `metadata` send (see
        TestMapUdpMetadata.test_sent_first_time_metadata_is_known), so this
        asserts on the `position`-typed sends specifically, not on the
        socket's total call count."""
        p, mock_redis = _make_processor()
        mock_sock = _enable_map_udp(p)
        mock_redis.evalsha.return_value = None

        msg = InboundMessage(
            raw="00" * 14, icao_hex="A8AE7F", received_at=time.time(), source="1090",
        )
        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "latitude": 1.0, "longitude": 2.0}, msg)

        sent = [json.loads(c.args[0].decode("utf-8")) for c in mock_sock.sendto.call_args_list]
        position_sends = [s for s in sent if s["type"] == "position"]
        assert len(position_sends) == 1
        assert position_sends[0]["icao_hex"] == "A8AE7F"


class TestMapUdpPositionThrottle:
    """MAP_UDP_POSITION_MIN_INTERVAL_SECONDS -- a per-icao_hex minimum
    spacing between `position` sends, keyed on each message's own
    received_at (see _MapUdpPublisher.should_send_position), never applied
    to `metadata` sends."""

    def _enable_with_interval(self, p, interval: float) -> MagicMock:
        publisher = _MapUdpPublisher("127.0.0.1", 9999, min_position_interval_seconds=interval)
        mock_sock = MagicMock()
        publisher._sock = mock_sock
        p._map_udp = publisher
        return mock_sock

    def test_second_position_within_interval_is_suppressed(self):
        p, _ = _make_processor()
        mock_sock = self._enable_with_interval(p, 1.0)
        f = _make_map_flight(p)

        with patch("message_processor.main.time.time", return_value=1757000000.5):
            p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, 1757000000.0)
            p._publish_map_position(f, {"latitude": 1.1, "longitude": 2.1}, 1757000000.5)

        assert mock_sock.sendto.call_count == 1

    def test_position_after_interval_elapsed_is_sent(self):
        p, _ = _make_processor()
        mock_sock = self._enable_with_interval(p, 1.0)
        f = _make_map_flight(p)

        with patch("message_processor.main.time.time", return_value=1757000001.5):
            p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, 1757000000.0)
            p._publish_map_position(f, {"latitude": 1.1, "longitude": 2.1}, 1757000001.5)

        assert mock_sock.sendto.call_count == 2

    def test_throttle_is_per_icao_hex(self):
        """One aircraft's throttled send must never suppress a different
        aircraft's position in the same window."""
        p, _ = _make_processor()
        mock_sock = self._enable_with_interval(p, 1.0)
        f1 = _make_map_flight(p, icao_hex="A8AE7F")
        f2 = _make_map_flight(p, icao_hex="B00000")

        with patch("message_processor.main.time.time", return_value=1757000000.1):
            p._publish_map_position(f1, {"latitude": 1.0, "longitude": 2.0}, 1757000000.0)
            p._publish_map_position(f2, {"latitude": 3.0, "longitude": 4.0}, 1757000000.1)

        assert mock_sock.sendto.call_count == 2

    def test_metadata_is_never_throttled(self):
        """A change-gated metadata send must go out even when a position
        for the same aircraft was just suppressed by the throttle."""
        p, _ = _make_processor()
        mock_sock = self._enable_with_interval(p, 1.0)
        f = _make_map_flight(p)
        f.aircraft = {"icao_hex": "A8AE7F"}
        f.ident = "DAL2"

        with patch("message_processor.main.time.time", return_value=1757000000.5):
            p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, 1757000000.0)
            p._publish_map_position(f, {"latitude": 1.1, "longitude": 2.1}, 1757000000.5)
            p._maybe_publish_map_metadata(f, 1757000000.5)

        sent = [json.loads(c.args[0].decode("utf-8")) for c in mock_sock.sendto.call_args_list]
        assert [s["type"] for s in sent] == ["position", "metadata"]


class TestMapUdpMetadata:
    def _make_flight(self, p) -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = 1757000000.0
        f.last_message = 1757000000.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.aircraft = {"icao_hex": "A8AE7F", "registration": "N12345"}
        f.ident = "DAL2"
        f.save()
        return f

    def test_payload_matches_completed_flight_minus_rule_positions_velocities_id(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)

        p._maybe_publish_map_metadata(f, time.time())

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        expected = p._build_flight_notification_payload(f)
        expected["type"] = "metadata"
        expected["processor_id"] = "0"
        expected["flight_ttl_seconds"] = p._flight_ttl_seconds
        assert payload == expected
        assert "rule" not in payload
        assert "positions" not in payload
        assert "velocities" not in payload
        assert "_id" not in payload

    def test_sent_first_time_metadata_is_known(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)
        assert f.map_metadata_hash is None

        p._maybe_publish_map_metadata(f, time.time())

        mock_sock.sendto.assert_called_once()
        assert f.map_metadata_hash is not None

    def test_not_resent_when_nothing_relevant_changed(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)

        p._maybe_publish_map_metadata(f, time.time())
        p._maybe_publish_map_metadata(f, time.time())
        p._maybe_publish_map_metadata(f, time.time())

        mock_sock.sendto.assert_called_once()

    def test_resent_when_a_relevant_field_changes(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)

        p._maybe_publish_map_metadata(f, time.time())
        assert mock_sock.sendto.call_count == 1

        f.squawk = "1200"
        p._maybe_publish_map_metadata(f, time.time())
        assert mock_sock.sendto.call_count == 2

        payload = _sent_payload(mock_sock)
        assert payload["squawk"] == "1200"

    def test_resent_when_a_rule_match_alone_changes(self):
        """A rule match with no other metadata-relevant field changing must
        still trigger a resend -- matched_rules is part of the hashed
        snapshot."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)

        p._maybe_publish_map_metadata(f, time.time())
        assert mock_sock.sendto.call_count == 1

        f.matched_rules.append("rule_a")
        p._maybe_publish_map_metadata(f, time.time())
        assert mock_sock.sendto.call_count == 2

        payload = _sent_payload(mock_sock)
        assert payload["matched_rules"] == ["rule_a"]

    def test_suppressed_when_message_older_than_max_lag(self, caplog):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p)
        old_received_at = time.time() - (MAX_MESSAGE_LAG_SECONDS + 60)

        with caplog.at_level(logging.DEBUG, logger="message_processor"):
            p._maybe_publish_map_metadata(f, old_received_at)

        mock_sock.sendto.assert_not_called()
        assert f.map_metadata_hash is None
        assert "A8AE7F" in caplog.text

    def test_send_failure_does_not_propagate(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        mock_sock.sendto.side_effect = OSError("network unreachable")
        f = self._make_flight(p)

        # Must not raise, and the hash still advances (send is best-effort;
        # a permanently unreachable destination must not force a resend of
        # unchanged metadata on every single message forever).
        p._maybe_publish_map_metadata(f, time.time())
        assert f.map_metadata_hash is not None


class TestMapHeartbeatLoop:
    """_map_heartbeat_loop -- the dedicated 5s liveness beacon, independent
    of aircraft traffic. See message_processor.main.MAP_HEARTBEAT_INTERVAL_SECONDS."""

    def _run_one_heartbeat_tick(self, p) -> None:
        """Same pattern as TestFallback's _run_one_telemetry_tick: the
        mocked time.sleep sets _shutdown so the loop body runs exactly
        once and then the while loop exits, actually exercising the real
        method rather than re-implementing its conditional here."""
        def fake_sleep(_seconds):
            p._shutdown.set()

        with patch("message_processor.main.time.sleep", side_effect=fake_sleep):
            p._map_heartbeat_loop()

    def test_no_op_when_map_udp_disabled(self):
        p, _ = _make_processor()
        assert p._map_udp.enabled is False
        # Must not raise even though there's no socket at all.
        self._run_one_heartbeat_tick(p)

    def test_fires_when_never_sent_before(self):
        """An idle processor that has never sent anything on the map UDP
        feed must emit a heartbeat on its very first tick."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        assert p._map_udp.last_sent_at is None

        with patch("message_processor.main.time.time", return_value=1757000000.0):
            self._run_one_heartbeat_tick(p)

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        assert payload == {
            "type": "heartbeat",
            "processor_id": "0",
            "ts": 1757000000.0,
        }

    def test_skipped_when_position_sent_within_the_window(self):
        """Acceptance criterion: a message processor with steady
        position/metadata traffic must almost never emit a standalone
        heartbeat -- simulate a recent position send, tick the heartbeat
        loop, and confirm send() was not called with a heartbeat payload."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = TestMapUdpPosition()._make_flight(p)

        with patch("message_processor.main.time.time", return_value=1757000000.0):
            p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, 1757000000.0)
        mock_sock.reset_mock()

        with patch(
            "message_processor.main.time.time",
            return_value=1757000000.0 + MAP_HEARTBEAT_INTERVAL_SECONDS - 1,
        ):
            self._run_one_heartbeat_tick(p)

        mock_sock.sendto.assert_not_called()

    def test_skipped_when_metadata_sent_within_the_window(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = TestMapUdpMetadata()._make_flight(p)

        with patch("message_processor.main.time.time", return_value=1757000000.0):
            p._maybe_publish_map_metadata(f, 1757000000.0)
        mock_sock.reset_mock()

        with patch(
            "message_processor.main.time.time",
            return_value=1757000000.0 + MAP_HEARTBEAT_INTERVAL_SECONDS - 1,
        ):
            self._run_one_heartbeat_tick(p)

        mock_sock.sendto.assert_not_called()

    def test_fires_when_idle_past_the_window(self):
        """Acceptance criterion: an idle processor emits a heartbeat every
        ~5s -- once the skip window has fully elapsed since the last send
        (of any type), the next tick sends one."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = TestMapUdpPosition()._make_flight(p)

        with patch("message_processor.main.time.time", return_value=1757000000.0):
            p._publish_map_position(f, {"latitude": 1.0, "longitude": 2.0}, 1757000000.0)
        mock_sock.reset_mock()

        with patch(
            "message_processor.main.time.time",
            return_value=1757000000.0 + MAP_HEARTBEAT_INTERVAL_SECONDS,
        ):
            self._run_one_heartbeat_tick(p)

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        assert payload["type"] == "heartbeat"

    def test_heartbeat_not_suppressed_by_max_message_lag(self):
        """Unlike position/metadata, a heartbeat has no source-message
        timestamp to be "stale" relative to -- it must always send once the
        skip-if-recent check passes, regardless of MAX_MESSAGE_LAG_SECONDS."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)

        # A very large fixed "now" simulates a long-idle process -- there
        # is no message-age concept here at all, so nothing should suppress
        # this send.
        with patch("message_processor.main.time.time", return_value=1757000000.0 + 10_000):
            self._run_one_heartbeat_tick(p)

        mock_sock.sendto.assert_called_once()

    def test_send_failure_does_not_propagate(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        mock_sock.sendto.side_effect = OSError("network unreachable")

        # Must not raise.
        self._run_one_heartbeat_tick(p)


class TestMapMetadataResendLoop:
    """_map_metadata_resend_loop / _resend_all_map_metadata -- the
    unconditional periodic counterpart to the change-gated
    _maybe_publish_map_metadata. See
    message_processor.main.MAP_METADATA_RESEND_INTERVAL_SECONDS."""

    def _make_flight(self, p, icao_hex: str, last_message: Optional[float] = None) -> Flight:
        if last_message is None:
            last_message = time.time()
        f = Flight(p._db)
        f.icao_hex = icao_hex
        f.flight_id = f"fid-{icao_hex}"
        f.first_message = last_message
        f.last_message = last_message
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.aircraft = {"icao_hex": icao_hex, "registration": "N12345"}
        f.ident = "DAL2"
        f.save()
        return f

    def _run_one_resend_tick(self, p) -> MagicMock:
        """Same pattern as TestMapHeartbeatLoop._run_one_heartbeat_tick:
        the mocked time.sleep sets _shutdown so the loop body runs exactly
        once and then the while loop exits, actually exercising the real
        method rather than re-implementing its conditional here."""
        def fake_sleep(_seconds):
            p._shutdown.set()

        with patch("message_processor.main.time.sleep", side_effect=fake_sleep) as mock_sleep:
            p._map_metadata_resend_loop()
        return mock_sleep

    def test_ticks_at_the_configured_interval(self):
        p, _ = _make_processor()
        mock_sleep = self._run_one_resend_tick(p)
        mock_sleep.assert_called_once_with(MAP_METADATA_RESEND_INTERVAL_SECONDS)

    def test_no_op_when_map_udp_disabled(self):
        p, _ = _make_processor()
        assert p._map_udp.enabled is False
        self._make_flight(p, "A8AE7F")

        # Must not raise even though there's no socket at all, and must not
        # attempt a send.
        self._run_one_resend_tick(p)

    def test_resends_metadata_for_every_active_flight(self):
        """Acceptance criterion: every currently-active flight gets a
        `metadata` datagram on the periodic sweep, not just the one that
        most recently changed."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        self._make_flight(p, "A8AE7F")
        self._make_flight(p, "B00000")

        self._run_one_resend_tick(p)

        sent = [json.loads(c.args[0].decode("utf-8")) for c in mock_sock.sendto.call_args_list]
        assert len(sent) == 2
        assert {s["type"] for s in sent} == {"metadata"}
        assert {s["aircraft"]["icao_hex"] for s in sent} == {"A8AE7F", "B00000"}
        for s in sent:
            assert s["processor_id"] == "0"
            assert s["flight_ttl_seconds"] == p._flight_ttl_seconds

    def test_skips_flights_past_ttl_by_wall_clock(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        p._message_clock = 1.0
        self._make_flight(p, "A8AE7F")
        self._make_flight(p, "B00000", last_message=time.time() - p._flight_ttl_seconds - 5)

        self._run_one_resend_tick(p)

        sent = [json.loads(c.args[0].decode("utf-8")) for c in mock_sock.sendto.call_args_list]
        assert [s["aircraft"]["icao_hex"] for s in sent] == ["A8AE7F"]

    def test_fires_even_when_nothing_changed_since_the_last_send(self):
        """The whole point of the periodic sweep: a flight whose metadata
        already went out once, and never changes again, still gets resent
        on every tick -- unlike _maybe_publish_map_metadata, which stays
        silent forever after the first send once nothing changes."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p, "A8AE7F")
        p._maybe_publish_map_metadata(f, time.time())
        f.save()
        mock_sock.reset_mock()

        self._run_one_resend_tick(p)

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        assert payload["type"] == "metadata"

    def test_does_not_update_map_metadata_hash(self):
        """Unconditional resend must not touch flight.map_metadata_hash --
        that field belongs solely to the change-gated path, and stamping it
        here would risk masking a real change that arrives later."""
        p, _ = _make_processor()
        _enable_map_udp(p)
        self._make_flight(p, "A8AE7F")

        self._run_one_resend_tick(p)

        reloaded = Flight(p._db)
        reloaded.load("A8AE7F")
        assert reloaded.map_metadata_hash is None

    def test_change_triggered_send_still_fires_immediately_not_just_on_the_next_tick(self):
        """The ordinary change-gated path must remain fully independent of
        this periodic sweep: a real metadata change is sent right away by
        _maybe_publish_map_metadata, not deferred to the next resend tick."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p, "A8AE7F")
        p._maybe_publish_map_metadata(f, time.time())
        f.save()
        mock_sock.reset_mock()

        f.squawk = "1200"
        p._maybe_publish_map_metadata(f, time.time())

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        assert payload["type"] == "metadata"
        assert payload["squawk"] == "1200"

    def test_periodic_resend_does_not_suppress_a_later_real_change(self):
        """A periodic resend running in between two real messages must not
        corrupt change-detection such that a genuine subsequent change goes
        unnoticed by _maybe_publish_map_metadata."""
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        f = self._make_flight(p, "A8AE7F")
        p._maybe_publish_map_metadata(f, time.time())
        f.save()

        self._run_one_resend_tick(p)  # periodic sweep runs in between
        mock_sock.reset_mock()

        f.squawk = "1200"
        p._maybe_publish_map_metadata(f, time.time())

        mock_sock.sendto.assert_called_once()
        payload = _sent_payload(mock_sock)
        assert payload["squawk"] == "1200"

    def test_send_failure_does_not_propagate(self):
        p, _ = _make_processor()
        mock_sock = _enable_map_udp(p)
        mock_sock.sendto.side_effect = OSError("network unreachable")
        self._make_flight(p, "A8AE7F")

        # Must not raise.
        self._run_one_resend_tick(p)

    def test_start_launches_the_map_metadata_resend_thread(self):
        p, _ = _make_processor()
        with patch.object(p, "_connect_mqtt"), \
             patch.object(p, "_load_flight_ttl_seconds"), \
             patch("message_processor.main.threading.Thread") as mock_thread, \
             patch.object(p, "_consume_loop"):
            p._rules_engine.reload_if_changed.return_value = None
            p.start()

        names = {c.kwargs.get("name") for c in mock_thread.call_args_list}
        assert "map-metadata-resend" in names


class TestFlightMetadataSnapshot:
    def _make_flight(self, p) -> Flight:
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.save()
        return f

    def test_stable_for_unchanged_fields(self):
        p, _ = _make_processor()
        f = self._make_flight(p)
        f.ident = "DAL2"
        assert _flight_metadata_snapshot(f) == _flight_metadata_snapshot(f)

    def test_changes_when_a_tracked_field_changes(self):
        p, _ = _make_processor()
        f = self._make_flight(p)
        before = _flight_metadata_snapshot(f)
        f.squawk = "7700"
        after = _flight_metadata_snapshot(f)
        assert before != after

    def test_unaffected_by_untracked_fields(self):
        """positions/velocities/route_resolution_attempted/total_messages
        etc. are not part of the map UDP metadata payload, so they must not
        affect the snapshot."""
        p, _ = _make_processor()
        f = self._make_flight(p)
        before = _flight_metadata_snapshot(f)
        f.total_messages += 1
        after = _flight_metadata_snapshot(f)
        assert before == after

    def test_changes_when_matched_rules_changes(self):
        """matched_rules IS part of the map UDP metadata payload -- a rule
        match alone, with no other metadata-relevant field changing, must
        change the snapshot so _maybe_publish_map_metadata resends."""
        p, _ = _make_processor()
        f = self._make_flight(p)
        before = _flight_metadata_snapshot(f)
        f.matched_rules.append("rule_a")
        after = _flight_metadata_snapshot(f)
        assert before != after


# ---------------------------------------------------------------------------
# #1842: CAPTURE_RAW_FRAMES -- Flight.add_raw_frame()/_load_raw_frames()/
# to_completed_flight(load_raw_frames=...)
# ---------------------------------------------------------------------------

class TestFlightRawFrames:
    def _saved_flight(self, db, icao_hex="A8AE7F") -> Flight:
        f = Flight(db)
        f.icao_hex = icao_hex
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        return f

    def test_add_raw_frame_persists_and_appends_in_memory(self):
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="8DC060C558CD8752DDFC11838345", decoded=True))

        assert len(f.raw_frames) == 1
        assert f.raw_frames[0].raw == "8DC060C558CD8752DDFC11838345"
        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM raw_frames WHERE icao_hex=?", (f.icao_hex,))
        assert cur.fetchone()[0] == 1

    def test_add_raw_frame_records_decoded_false_for_a_failed_decode(self):
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="8DC060C599", decoded=False))

        assert f.raw_frames[0].decoded is False

    def test_add_raw_frame_allows_duplicate_timestamps(self):
        """Unlike add_position()/add_velocity(), there is no unique index on
        (icao_hex, timestamp) here -- real dual 978+1090 sightings of the
        same aircraft microseconds apart must never be silently dropped
        (see _SCHEMA's raw_frames comment / #1842)."""
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=5.0, source="1090", raw="AAAA", decoded=True))
        f.add_raw_frame(RawFrame(timestamp=5.0, source="978", raw="BBBB", decoded=True))

        assert len(f.raw_frames) == 2
        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM raw_frames WHERE icao_hex=? AND timestamp=5.0", (f.icao_hex,))
        assert cur.fetchone()[0] == 2

    def test_load_raw_frames_reads_full_history_in_timestamp_order(self):
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=2.0, source="1090", raw="SECOND", decoded=True))
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="FIRST", decoded=False))

        f2 = Flight(db)
        f2.load(f.icao_hex)
        assert f2.raw_frames == []  # load() itself never touches raw_frames
        f2._load_raw_frames()
        assert [r.raw for r in f2.raw_frames] == ["FIRST", "SECOND"]

    def test_delete_removes_raw_frames_rows(self):
        db = _make_db()
        f = self._saved_flight(db, "CCCCCC")
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))
        f.delete()

        cur = db.cursor()
        cur.execute("SELECT COUNT(*) FROM raw_frames WHERE icao_hex='CCCCCC'")
        assert cur.fetchone()[0] == 0

    def test_to_completed_flight_default_does_not_load_raw_frames(self):
        """Zero-overhead-when-unused: without load_raw_frames=True, a
        flight's persisted raw_frames rows (e.g. added in a prior process
        lifetime) are never queried or surfaced."""
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))

        f2 = Flight(db)
        f2.load(f.icao_hex)
        cf = f2.to_completed_flight()
        assert cf.raw_frames == []

    def test_to_completed_flight_load_raw_frames_true_loads_full_history(self):
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))
        f.add_raw_frame(RawFrame(timestamp=2.0, source="1090", raw="BBBB", decoded=False))

        f2 = Flight(db)
        f2.load(f.icao_hex)
        cf = f2.to_completed_flight(load_raw_frames=True)
        assert [r["raw"] for r in cf.raw_frames] == ["AAAA", "BBBB"]
        assert cf.raw_frames[1]["decoded"] is False

    def test_to_completed_flight_load_raw_frames_independent_of_load_all(self):
        """load_raw_frames=True must reload raw_frames even when
        load_all=False (the _evict_flight() shape: positions/velocities
        already loaded in full by flight.load(icao_hex, limit=False), no
        reason to reload those, but raw_frames was never touched by load()
        at all regardless)."""
        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))

        f2 = Flight(db)
        f2.load(f.icao_hex, limit=False)
        cf = f2.to_completed_flight(load_all=False, load_raw_frames=True)
        assert [r["raw"] for r in cf.raw_frames] == ["AAAA"]

    def test_to_completed_flight_raw_frames_use_to_dict_shape(self):
        from datetime import datetime as _dt

        db = _make_db()
        f = self._saved_flight(db)
        f.add_raw_frame(RawFrame(timestamp=1717100000.0, source="1090", raw="AAAA", decoded=True))

        cf = f.to_completed_flight(load_raw_frames=True)
        entry = cf.raw_frames[0]
        assert entry["timestamp"] == _dt.fromtimestamp(1717100000.0, tz=timezone.utc)
        assert entry["source"] == "1090"
        assert entry["decoded"] is True


# ---------------------------------------------------------------------------
# #1842: CAPTURE_RAW_FRAMES off (default) -- fully inert
# ---------------------------------------------------------------------------

class TestCaptureRawFramesOffByDefault:
    def test_defaults_to_false(self):
        p, _ = _make_processor()
        assert p._capture_raw_frames is False

    def test_config_true_is_wired_through(self):
        cfg = _minimal_config()
        cfg["capture_raw_frames"] = True
        p, _ = _make_processor(cfg=cfg)
        assert p._capture_raw_frames is True

    def test_decode_failure_still_short_circuits_in_process(self):
        """The exact pre-#1842 behavior: a message that fails to decode
        never reaches _update_flight, so no Flight row is created."""
        p, mock_redis = _make_processor()
        with patch.object(p, "_decode_message", return_value=None), \
             patch.object(p, "_update_flight") as mock_update:
            msg = InboundMessage(raw="00", icao_hex="A8AE7F", received_at=1.0, source="1090")
            p._process(msg)

        mock_update.assert_not_called()
        assert Flight(p._db).load("A8AE7F") is False

    def test_no_raw_frames_table_writes_for_a_decoded_message(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=1.0, source="1090")
        data = {"icao_hex": "A8AE7F", "squawk": "1200", "verified": True}

        with p._db_lock:
            p._update_flight(data, msg)

        cur = p._db.cursor()
        cur.execute("SELECT COUNT(*) FROM raw_frames")
        assert cur.fetchone()[0] == 0

    def test_no_raw_frames_queue_declared_on_connect(self):
        p, _ = _make_processor()
        channel = MagicMock()
        channel.start_consuming.side_effect = lambda: p._shutdown.set()
        with patch("message_processor.main.pika.BlockingConnection") as MockConnection:
            MockConnection.return_value.channel.return_value = channel
            p._consume_loop()

        declared = {c.kwargs.get("queue") for c in channel.queue_declare.call_args_list}
        assert RAW_FRAMES_QUEUE_NAME not in declared

    def test_completed_flight_never_carries_raw_frames_regardless_of_archive_path(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = None
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()

        completed = f.to_completed_flight(load_raw_frames=p._capture_raw_frames)
        assert completed.raw_frames == []


# ---------------------------------------------------------------------------
# #1842: CAPTURE_RAW_FRAMES on -- capture at reception time
# ---------------------------------------------------------------------------

class TestCaptureRawFramesOn:
    def _processor(self):
        cfg = _minimal_config()
        cfg["capture_raw_frames"] = True
        p, mock_redis = _make_processor(cfg=cfg)
        mock_redis.evalsha.return_value = None
        return p, mock_redis

    def test_decoded_message_captured_with_decoded_true(self):
        p, _ = self._processor()
        msg = InboundMessage(raw="8D" + "00" * 12, icao_hex="A8AE7F", received_at=1.0, source="1090")
        data = {"icao_hex": "A8AE7F", "squawk": "1200", "verified": True}

        with p._db_lock:
            p._update_flight(data, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        f._load_raw_frames()
        assert len(f.raw_frames) == 1
        assert f.raw_frames[0].decoded is True
        assert f.raw_frames[0].raw == msg.raw
        assert f.raw_frames[0].source == "1090"

    def test_undecoded_stand_in_frame_never_publishes_to_map(self):
        p, _ = self._processor()
        mock_sock = _enable_map_udp(p)
        msg = InboundMessage(raw="5D" + "00" * 6, icao_hex="A8AE7F", received_at=time.time(), source="1090")

        with patch.object(p, "_decode_message", return_value=None):
            p._process(msg)

        types = [json.loads(c.args[0].decode("utf-8"))["type"] for c in mock_sock.sendto.call_args_list]
        assert "position" not in types
        assert Flight(p._db).load("A8AE7F")

    def test_process_routes_a_decode_failure_into_update_flight(self):
        """The core #1842 behavior change while the flag is on: a message
        that fails to decode no longer short-circuits in _process() -- it's
        still recorded, tagged decoded=False, against whatever flight this
        icao_hex belongs to."""
        p, _ = self._processor()
        msg = InboundMessage(raw="8DBADBAD", icao_hex="A8AE7F", received_at=1.0, source="1090")

        with patch.object(p, "_decode_message", return_value=None):
            p._process(msg)

        f = Flight(p._db)
        assert f.load("A8AE7F") is True
        f._load_raw_frames()
        assert len(f.raw_frames) == 1
        assert f.raw_frames[0].decoded is False
        assert f.raw_frames[0].raw == msg.raw

    def test_garbled_first_sighting_creates_a_flight_row(self):
        """Documented edge case from #1842: with the flag on, a completely
        garbled first-ever message from a never-before-seen aircraft now
        creates a flight row too, purely to have somewhere to attach the
        captured frame -- this never happens with the flag off."""
        p, _ = self._processor()
        msg = InboundMessage(raw="8DBADBAD", icao_hex="FFFFFF", received_at=1.0, source="1090")

        with patch.object(p, "_decode_message", return_value=None):
            p._process(msg)

        assert Flight(p._db).load("FFFFFF") is True

    def test_decoded_cleanly_but_nothing_extracted_is_also_decoded_false(self):
        """A message that decodes cleanly but yields nothing this system
        currently parses out (e.g. an ACAS RA broadcast) is indistinguishable,
        by design, from a genuine decode failure -- both collapse to
        data == {"icao_hex": ...} by the time _update_flight sees them."""
        p, _ = self._processor()
        msg = InboundMessage(raw="8DBADBAD", icao_hex="A8AE7F", received_at=1.0, source="1090")
        data = {"icao_hex": "A8AE7F"}  # exactly what _decode_1090 would return if len(data) == 1

        with p._db_lock:
            p._update_flight(data, msg)

        f = Flight(p._db)
        f.load("A8AE7F")
        f._load_raw_frames()
        assert f.raw_frames[0].decoded is False

    def test_no_unique_constraint_dual_source_sightings_both_captured(self):
        """Real scenario from the #1835/#1836 investigation: 978 and 1090
        sightings of the same aircraft microseconds apart must both be
        captured, not collide on a shared unique index."""
        p, _ = self._processor()
        t = 1_700_000_000.000345
        msg_1090 = InboundMessage(raw="8D" + "11" * 12, icao_hex="A8AE7F", received_at=t, source="1090")
        msg_978 = InboundMessage(raw="8D" + "22" * 12, icao_hex="A8AE7F", received_at=t, source="978")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "1200", "verified": True}, msg_1090)
            p._update_flight({"icao_hex": "A8AE7F", "squawk": "1200", "verified": True}, msg_978)

        f = Flight(p._db)
        f.load("A8AE7F")
        f._load_raw_frames()
        assert len(f.raw_frames) == 2

    def test_raw_frames_queue_declared_on_connect(self):
        p, _ = self._processor()
        channel = MagicMock()
        channel.start_consuming.side_effect = lambda: p._shutdown.set()
        with patch("message_processor.main.pika.BlockingConnection") as MockConnection:
            MockConnection.return_value.channel.return_value = channel
            p._consume_loop()

        channel.queue_declare.assert_any_call(
            queue=RAW_FRAMES_QUEUE_NAME,
            durable=True,
            arguments={"x-message-ttl": 8 * 3600 * 1000, "x-max-length-bytes": DEFAULT_DEAD_LETTER_MAX_BYTES},
        )

    def _connected_processor(self):
        p, _ = self._processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True
        return p, mock_channel, mock_connection

    def test_maybe_publish_raw_frames_publishes_when_flight_has_frames(self):
        p, mock_channel, _ = self._connected_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))
        completed = f.to_completed_flight(load_raw_frames=True)

        p._maybe_publish_raw_frames(completed)

        mock_channel.basic_publish.assert_called_once()
        assert mock_channel.basic_publish.call_args.kwargs["routing_key"] == RAW_FRAMES_QUEUE_NAME
        body = json.loads(mock_channel.basic_publish.call_args.kwargs["body"])
        assert body["raw_frames"][0]["raw"] == "AAAA"

    def test_maybe_publish_raw_frames_is_a_no_op_when_flight_has_no_frames(self):
        """Most flights (even with the flag on) will simply never have hit
        a capture-worthy event -- no reason to publish an empty payload."""
        p, mock_channel, _ = self._connected_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        completed = f.to_completed_flight(load_raw_frames=True)

        p._maybe_publish_raw_frames(completed)

        mock_channel.basic_publish.assert_not_called()

    def test_publish_raw_frames_is_best_effort_on_publish_failure(self):
        """Unlike _archive(), a raw-frames publish failure must never touch
        _rmq_connected or the SQLite fallback -- losing a debug record to a
        transient RabbitMQ hiccup is an accepted loss for this opt-in
        feature, not a data-loss incident."""
        p, mock_channel, _ = self._connected_processor()
        mock_channel.basic_publish.side_effect = RuntimeError("boom")
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))
        completed = f.to_completed_flight(load_raw_frames=True)

        p._maybe_publish_raw_frames(completed)  # must not raise

        assert p._rmq_connected is True
        assert p._fallback.depth() == 0

    def test_publish_raw_frames_is_a_no_op_when_not_connected(self):
        p, _ = self._processor()
        p._rmq_connected = False
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))
        completed = f.to_completed_flight(load_raw_frames=True)

        p._maybe_publish_raw_frames(completed)  # must not raise, no fallback

        assert p._fallback.depth() == 0

    def test_publish_raw_frames_does_not_set_mandatory(self):
        """Best-effort: no publisher-confirm-driven UnroutableError handling
        needed the way _archive() has, since there is nothing to fall back
        to here."""
        p, mock_channel, _ = self._connected_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))
        completed = f.to_completed_flight(load_raw_frames=True)

        p._maybe_publish_raw_frames(completed)

        assert "mandatory" not in mock_channel.basic_publish.call_args.kwargs

    def test_gap_beyond_ttl_publishes_raw_frames_for_the_completed_flight(self):
        """Integration through _update_flight's gap-triggered re-archive
        path: the old flight's captured frames must reach the raw-frames
        queue, not just the ordinary eviction path."""
        p, mock_channel, _ = self._connected_processor()
        old_time = 1_700_000_000.0
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "old-flight-id"
        f.first_message = old_time - 100
        f.last_message = old_time
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=old_time, source="1090", raw="OLDFRAME", decoded=True))

        ttl = p._flight_ttl_seconds
        new_time = old_time + ttl + 50
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=new_time, source="1090")
        data = {"icao_hex": "A8AE7F"}

        with p._db_lock:
            p._update_flight(data, msg)

        raw_frames_calls = [
            c for c in mock_channel.basic_publish.call_args_list
            if c.kwargs.get("routing_key") == RAW_FRAMES_QUEUE_NAME
        ]
        assert len(raw_frames_calls) == 1
        body = json.loads(raw_frames_calls[0].kwargs["body"])
        assert body["raw_frames"][0]["raw"] == "OLDFRAME"

    def test_eviction_publishes_raw_frames_for_the_completed_flight(self):
        p, mock_channel, _ = self._connected_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "fid-1"
        f.first_message = p._message_clock - 10
        f.last_message = p._message_clock - 10
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=p._message_clock - 10, source="1090", raw="EVICTFRAME", decoded=True))
        p._message_clock += p._flight_ttl_seconds + 1

        p._evict_stale()

        raw_frames_calls = [
            c for c in mock_channel.basic_publish.call_args_list
            if c.kwargs.get("routing_key") == RAW_FRAMES_QUEUE_NAME
        ]
        assert len(raw_frames_calls) == 1
        body = json.loads(raw_frames_calls[0].kwargs["body"])
        assert body["raw_frames"][0]["raw"] == "EVICTFRAME"

    def test_notification_payload_never_includes_raw_frames(self):
        """MQTT rule notifications / map UDP metadata must be unaffected by
        this feature -- _build_flight_notification_payload() must drop
        raw_frames even though `flight` may carry this message's own
        just-added frame in memory."""
        p, _ = self._processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="AAAA", decoded=True))

        notification = p._build_flight_notification_payload(f)

        assert "raw_frames" not in notification


# ---------------------------------------------------------------------------
# #1842 acceptance criterion, verified explicitly and in isolation: the
# permanent archive path (_archive() -> skyfollower-archive) must NEVER
# carry raw frames, unconditionally -- regardless of CAPTURE_RAW_FRAMES.
# ---------------------------------------------------------------------------

class TestArchiveNeverCarriesRawFrames:
    def _flight_with_raw_frames(self, p) -> "CompletedFlight":
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=1.0, source="1090", raw="SECRET-RAW-FRAME", decoded=True))
        return f.to_completed_flight(load_raw_frames=True)

    def _connected_processor(self):
        cfg = _minimal_config()
        cfg["capture_raw_frames"] = True
        p, mock_redis = _make_processor(cfg=cfg)
        mock_redis.evalsha.return_value = None
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True
        return p, mock_channel

    def test_archive_payload_excludes_raw_frames_even_when_present_and_flag_on(self):
        """The central invariant: CAPTURE_RAW_FRAMES=True, a completed
        flight with non-empty raw_frames, published through the real
        _archive() path -- the payload that reaches skyfollower-archive
        must contain zero trace of the captured frame, by key or by value."""
        p, mock_channel = self._connected_processor()
        completed = self._flight_with_raw_frames(p)
        assert completed.raw_frames  # sanity: the flight really did capture something

        p._archive(completed)

        archive_calls = [
            c for c in mock_channel.basic_publish.call_args_list
            if c.kwargs.get("routing_key") == ARCHIVE_QUEUE_NAME
        ]
        assert len(archive_calls) == 1
        raw_body = archive_calls[0].kwargs["body"]
        assert b"raw_frames" not in raw_body
        assert b"SECRET-RAW-FRAME" not in raw_body
        parsed = json.loads(raw_body)
        assert "raw_frames" not in parsed

    def test_archive_payload_excludes_raw_frames_when_flag_off_too(self):
        """Unconditional means unconditional: even a flight that somehow
        carries raw_frames while CAPTURE_RAW_FRAMES is off (e.g. a stale
        in-memory object, or a future bug in the capture-side gating) must
        never leak it into the archive payload -- _archive()'s exclude is
        not gated on the setting at all."""
        p, _ = _make_processor()
        mock_channel = MagicMock()
        mock_connection = MagicMock()
        mock_connection.add_callback_threadsafe.side_effect = lambda cb: cb()
        p._rmq_channel = mock_channel
        p._rmq_connection = mock_connection
        p._rmq_connected = True

        db = _make_db()
        f = Flight(db)
        f.icao_hex = "A8AE7F"
        f.first_message = 1.0
        f.last_message = 1.0
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        # Force raw_frames into the in-memory object directly -- simulating
        # exactly the "stale object / future gating bug" scenario the
        # invariant must survive even though normal code never does this
        # while the flag is off.
        f.raw_frames = [RawFrame(timestamp=1.0, source="1090", raw="LEAKED-FRAME", decoded=True)]
        completed = f.to_completed_flight()
        completed.raw_frames = ["should never reach the archive"]

        p._archive(completed)

        raw_body = mock_channel.basic_publish.call_args.kwargs["body"]
        assert b"raw_frames" not in raw_body
        assert b"LEAKED-FRAME" not in raw_body

    def test_fallback_payload_also_excludes_raw_frames(self):
        """The SQLite fallback path (RabbitMQ unavailable) serializes the
        same excluded payload -- not a second, unguarded serialization that
        could reintroduce raw_frames."""
        cfg = _minimal_config()
        cfg["capture_raw_frames"] = True
        p, mock_redis = _make_processor(cfg=cfg)
        mock_redis.evalsha.return_value = None
        p._rmq_connected = False
        completed = self._flight_with_raw_frames(p)

        p._archive(completed)

        assert p._fallback.depth() == 1
        published = []
        p._fallback.drain(lambda payload: published.append(payload))
        assert published
        assert "raw_frames" not in published[0]
        assert "SECRET-RAW-FRAME" not in published[0]

    def test_end_to_end_process_flag_on_archive_excludes_but_raw_frames_queue_includes(self):
        """Full-stack check through _process()/_update_flight()'s gap path:
        with the flag on, the same completed flight ends up on both queues,
        but only one of them ever sees the raw frame."""
        p, mock_channel = self._connected_processor()

        old_time = 1_700_000_000.0
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.flight_id = "old-flight-id"
        f.first_message = old_time - 100
        f.last_message = old_time
        f.total_messages = 1
        f.receiver_sources = ["1090"]
        f.save()
        f.add_raw_frame(RawFrame(timestamp=old_time, source="1090", raw="SECRET-RAW-FRAME", decoded=True))

        ttl = p._flight_ttl_seconds
        new_time = old_time + ttl + 50
        msg = InboundMessage(raw="00" * 14, icao_hex="A8AE7F", received_at=new_time, source="1090")

        with p._db_lock:
            p._update_flight({"icao_hex": "A8AE7F"}, msg)

        archive_body = next(
            c.kwargs["body"] for c in mock_channel.basic_publish.call_args_list
            if c.kwargs.get("routing_key") == ARCHIVE_QUEUE_NAME
        )
        raw_frames_body = next(
            c.kwargs["body"] for c in mock_channel.basic_publish.call_args_list
            if c.kwargs.get("routing_key") == RAW_FRAMES_QUEUE_NAME
        )
        assert b"SECRET-RAW-FRAME" not in archive_body
        assert b"SECRET-RAW-FRAME" in raw_frames_body


def _noscript_then(result):
    calls = {"n": 0}

    def _side_effect(*_args):
        calls["n"] += 1
        if calls["n"] == 1:
            raise redis.exceptions.NoScriptError("NOSCRIPT No matching script")
        return result

    return _side_effect


class TestLuaScriptReloadOnNoScript:
    def test_enrich_aircraft_reloads_merge_script(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.side_effect = _noscript_then(
            json.dumps({"icao_hex": "A8AE7F", "registration": "N659DL"})
        )
        mock_redis.script_load.reset_mock()

        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        p._enrich_aircraft(f)

        assert f.aircraft["registration"] == "N659DL"
        mock_redis.script_load.assert_called_once_with(p._merge_lua)

    def test_route_resolution_reloads_route_script(self):
        p, mock_redis = _make_processor()
        airports = [
            {"icao_code": "KJFK", "latitude": 40.6398, "longitude": -73.7789},
            {"icao_code": "KATL", "latitude": 33.6367, "longitude": -84.4281},
        ]
        mock_redis.evalsha.side_effect = _noscript_then(json.dumps(airports))
        mock_redis.script_load.reset_mock()
        f = TestMaybeResolveRoute()._make_ready_flight(p)

        p._maybe_resolve_route(f)

        mock_redis.script_load.assert_called_once_with(p._route_lua)
        assert f.origin == airports[0]
        assert f.destination == airports[1]

    def test_period_counter_flush_reloads_incr_script(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.side_effect = _noscript_then(1)
        mock_redis.script_load.reset_mock()
        p._total_messages_processed.record(3)

        p._flush_period_counters()

        mock_redis.script_load.assert_called_once_with(p._incr_period_counter_lua)
        keys = [c.args[2] for c in mock_redis.evalsha.call_args_list]
        assert keys.count(metrics_total_messages_processed_key(p._id, "hour")) == 2
        assert metrics_total_messages_processed_key(p._id, "today") in keys


class TestLuaScriptReloadLive:
    # SCRIPT FLUSH is server-wide; don't share this Redis with a concurrent test run.

    def test_enrichment_survives_script_flush(self):
        client = redis.Redis(
            host=os.environ.get("REDIS_TEST_HOST", "localhost"),
            port=int(os.environ.get("REDIS_TEST_PORT", "6379")),
            decode_responses=True, socket_connect_timeout=2,
        )
        try:
            client.ping()
        except (redis.exceptions.RedisError, OSError):
            pytest.skip("No Redis reachable for live script-reload testing")

        p, _ = _make_processor()
        p._redis = client
        p._merge_lua = (pathlib.Path(_REPO_ROOT) / "shared" / "lua" / "merge_aircraft.lua").read_text()
        p._merge_sha = client.script_load(p._merge_lua)

        hex_ = "FFFD" + uuid.uuid4().hex[:2].upper()
        key = f"aircraft:registry:{hex_}"
        client.json().set(key, "$", {"registration": "N5551T"})
        try:
            first = Flight(p._db)
            first.icao_hex = hex_
            p._enrich_aircraft(first)
            assert first.aircraft["registration"] == "N5551T"

            client.script_flush()

            second = Flight(p._db)
            second.icao_hex = hex_
            p._enrich_aircraft(second)
            assert second.aircraft["registration"] == "N5551T"
        finally:
            client.delete(key)
            client.close()


class TestSharedEnrichmentHelpers:
    def test_enrich_aircraft_uses_shared_post_processing(self):
        p, mock_redis = _make_processor()
        mock_redis.evalsha.return_value = '{"icao_hex": "A8AE7F"}'
        with patch(
            "message_processor.main.split_merged_aircraft",
            return_value=({"icao_hex": "A8AE7F", "registration": "N1"}, {"names": ["X"]}),
        ) as split:
            f = Flight(p._db)
            f.icao_hex = "A8AE7F"
            p._enrich_aircraft(f)
        split.assert_called_once_with('{"icao_hex": "A8AE7F"}')
        assert f.aircraft == {"icao_hex": "A8AE7F", "registration": "N1"}
        assert f.registrant == {"names": ["X"]}

    def test_enrich_operator_uses_shared_skip_rules(self):
        p, mock_redis = _make_processor()
        f = Flight(p._db)
        f.icao_hex = "A8AE7F"
        f.ident = "DAL659"
        with patch("message_processor.main.operator_lookup_prefix", return_value=None) as prefix:
            p._enrich_operator(f)
        prefix.assert_called_once_with("DAL659", f.aircraft)
        mock_redis.json.return_value.get.assert_not_called()


class TestWithoutMqtt:
    def test_blank_host_disables_mqtt(self):
        p, _ = _make_processor()
        p._cfg["mqtt"] = {"host": "", "port": 1883, "username": "", "password": ""}

        p._connect_mqtt()

        assert p._mqtt is None
