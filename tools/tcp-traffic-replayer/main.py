#!/usr/bin/env python3
"""
SkyFollower TCP Traffic Replayer

Reads a captured NDJSON file (from tools/traffic-recorder) and serves its
1090 MHz messages over a raw TCP *listen* socket in readsb's wire format
(``*<hex>;``), so an unmodified receiver can be pointed at this tool via its
normal ``sources`` config instead of a real readsb instance.

Two replay modes:

  relative  - preserves the original inter-message timing from received_at
  stress    - sends back-to-back with no artificial pacing, letting TCP flow
              control (a blocking sendall stalling on a full send buffer) be
              the only backpressure

Usage:
    python main.py --input capture.ndjson    --mode relative --port 30002
    python main.py --input capture.ndjson.gz --mode stress   --port 30002
    python main.py --input 5M.ndjson.gz --mode stress --loop 6 --rate 4000
"""

from __future__ import annotations

import argparse
import gzip
import json
import signal
import socket
import sys
import threading
import time

# readsb sends each Mode S frame as ``*<hex>;`` followed by a newline; the
# receiver's parser (shared/adsb_1090.py's parse_tcp_stream) collects the hex
# characters between ``*`` and ``;``. Only source=="1090" rows are served.
SOURCE_1090 = "1090"

# How often the running "sent" counter is printed during a replay.
PROGRESS_INTERVAL_SECONDS = 5

# A stall longer than this (e.g. TCP backpressure) re-bases the --rate
# schedule instead of being made up with a burst.
RATE_MAX_LAG_SECONDS = 1.0


def timestamp() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time()))


def _log(text: str) -> None:
    print(f"{timestamp()}  {text}", flush=True)


# ---------------------------------------------------------------------------
# Capture loading (pure - no socket, unit-testable)
# ---------------------------------------------------------------------------

def load_messages(path: str) -> tuple[list[dict], int]:
    """Load an NDJSON capture, keep only ``source == "1090"`` rows, and sort
    them by ``received_at``. ``.gz`` paths are read as gzip; malformed JSON
    lines warn to stderr and are skipped. Returns ``(kept_messages,
    discarded_count)``."""
    opener = gzip.open if path.endswith(".gz") else open
    kept: list[dict] = []
    discarded = 0
    with opener(path, "rt") as handle:
        for lineno, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError as exc:
                print(f"Warning: skipping line {lineno}: {exc}", file=sys.stderr)
                continue
            if message.get("source") == SOURCE_1090:
                kept.append(message)
            else:
                discarded += 1

    kept.sort(key=lambda message: message["received_at"])
    return kept, discarded


# ---------------------------------------------------------------------------
# Wire format (pure - unit-testable)
# ---------------------------------------------------------------------------

def format_frame(raw: str) -> bytes:
    """Encode one raw Mode S hex string as a readsb wire frame: ``*<hex>;``
    plus a trailing newline. Round-trips through
    ``shared.adsb_1090.parse_tcp_stream``."""
    return b"*" + raw.encode("ascii") + b";\n"


# ---------------------------------------------------------------------------
# Replay (timing + formatting logic; the socket sits behind a plain
#         ``.sendall(bytes)`` sink so this is unit-testable with a fake sink
#         and a fake clock, exactly as tools/traffic-replayer's replay() is)
# ---------------------------------------------------------------------------

class ReplayOutcome:
    """Result of one replay pass over the capture."""

    __slots__ = ("sent", "total", "reason")

    # reason: "complete", "connection-closed" (real message loss), or "stopped".
    def __init__(self, sent: int, total: int, reason: str):
        self.sent = sent
        self.total = total
        self.reason = reason

    @property
    def complete(self) -> bool:
        return self.reason == "complete"


def replay(
    messages: list[dict],
    sink,
    mode: str,
    stop_event: threading.Event,
    loops: int = 1,
    rate: float | None = None,
) -> ReplayOutcome:
    """Serve ``messages`` to ``sink`` (anything with ``.sendall(bytes)``),
    ``loops`` times back to back.

    In ``relative`` mode each message waits until its original offset from
    its loop's first ``received_at`` has elapsed, never bursting to catch up
    if behind. In ``stress`` mode there is no pacing -- only a blocking
    ``sendall`` stalling on a full send buffer can slow it down. ``rate``
    (messages/second) caps either mode across all loops.
    """
    per_loop = len(messages)
    total = per_loop * loops
    if total == 0:
        return ReplayOutcome(0, 0, "complete")

    first_ts = messages[0]["received_at"]
    last_ts = messages[-1]["received_at"]
    replay_start = time.monotonic()
    last_progress = replay_start
    last_progress_sent = 0
    rate_start = replay_start
    sent = 0

    for loop_index in range(loops):
        loop_start = time.monotonic()
        for message in messages:
            if stop_event.is_set():
                return ReplayOutcome(sent, total, "stopped")

            now = time.monotonic()
            target = now
            if mode == "relative":
                target = loop_start + (message["received_at"] - first_ts)
            if rate:
                rate_target = rate_start + sent / rate
                if now - rate_target > RATE_MAX_LAG_SECONDS:
                    rate_start += now - rate_target
                    rate_target = now
                target = max(target, rate_target)
            if target > now:
                time.sleep(target - now)

            try:
                sink.sendall(format_frame(message["raw"]))
            except OSError:
                return ReplayOutcome(sent, total, "connection-closed")
            sent += 1

            now = time.monotonic()
            if now - last_progress >= PROGRESS_INTERVAL_SECONDS:
                remaining = (last_ts - message["received_at"]) + (
                    (loops - loop_index - 1) * (last_ts - first_ts)
                )
                _print_progress(
                    sent, total, replay_start, now, mode, remaining,
                    sent - last_progress_sent, now - last_progress,
                )
                last_progress = now
                last_progress_sent = sent

    return ReplayOutcome(sent, total, "complete")


def _print_progress(
    sent, total, replay_start, now, mode, remaining, interval_sent, interval_seconds
):
    elapsed = now - replay_start
    rate = sent / elapsed if elapsed > 0 else 0
    current = interval_sent / interval_seconds if interval_seconds > 0 else 0
    suffix = f"  ~{remaining:.0f}s remaining" if mode == "relative" else ""
    _log(
        f"{sent:,}/{total:,} sent  {rate:,.0f} msg/s avg  "
        f"{current:,.0f} msg/s now{suffix}"
    )


# ---------------------------------------------------------------------------
# Socket glue
# ---------------------------------------------------------------------------

def _wait_for_disconnect(conn: socket.socket, stop_event: threading.Event) -> None:
    """Block after a completed replay until the client goes away (or the tool
    is stopped), so a still-connected receiver isn't forced into a reconnect
    loop by the tool closing the socket the instant the capture ends."""
    _log(
        "Full capture sent; holding the connection open. Restart the receiver "
        "to replay from the start, or Ctrl+C to exit."
    )
    conn.settimeout(1.0)
    while not stop_event.is_set():
        try:
            data = conn.recv(4096)
        except socket.timeout:
            continue
        except OSError:
            return
        if not data:
            _log("Receiver disconnected.")
            return


def _serve(
    listen_sock: socket.socket,
    messages: list[dict],
    mode: str,
    stop_event: threading.Event,
    loops: int = 1,
    rate: float | None = None,
) -> None:
    """Accept one connection at a time; each fresh connection replays the
    capture from the start (this tool has no resume-from-offset concept - a
    repeatable from-the-top replay is the point)."""
    total = len(messages) * loops

    while not stop_event.is_set():
        try:
            conn, addr = listen_sock.accept()
        except socket.timeout:
            continue
        except OSError:
            break

        _log(
            f"Receiver connected from {addr[0]}:{addr[1]} - replaying "
            f"{total:,} messages from the start ({mode} mode)"
        )
        conn.settimeout(None)
        start = time.monotonic()
        try:
            outcome = replay(messages, conn, mode, stop_event, loops, rate)
        except OSError:
            outcome = ReplayOutcome(0, total, "connection-closed")
        elapsed = time.monotonic() - start
        rate = outcome.sent / elapsed if elapsed > 0 else 0

        if outcome.reason == "complete":
            _log(
                f"Done: {outcome.sent:,}/{total:,} messages sent in "
                f"{elapsed:.1f}s ({rate:,.0f} msg/s average)"
            )
            _wait_for_disconnect(conn, stop_event)
        elif outcome.reason == "connection-closed":
            _log(
                f"Replay interrupted: {outcome.sent:,} / {total:,} sent before "
                f"the connection closed ({elapsed:.1f}s, {rate:,.0f} msg/s average)"
            )
        else:  # stopped
            _log(
                f"Replay stopped: {outcome.sent:,} / {total:,} sent "
                f"({elapsed:.1f}s, {rate:,.0f} msg/s average)"
            )

        try:
            conn.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="SkyFollower TCP Traffic Replayer")
    parser.add_argument(
        "--input",
        required=True,
        help="Input NDJSON capture file (.ndjson, or .ndjson.gz for a gzip-compressed capture)",
    )
    parser.add_argument(
        "--mode",
        choices=["relative", "stress"],
        required=True,
        help="relative: preserve original timing; stress: send as fast as the socket accepts",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=30002,
        help="TCP port to listen on (default: 30002, readsb's raw 1090 port)",
    )
    parser.add_argument(
        "--bind",
        default="0.0.0.0",
        help="Address to bind the listen socket to (default: 0.0.0.0)",
    )
    parser.add_argument(
        "--loop",
        type=int,
        default=1,
        help="Send the capture this many times over one connection (default: 1)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Cap the send rate at this many messages/second (default: uncapped)",
    )
    args = parser.parse_args()

    if args.loop < 1:
        parser.error("--loop must be at least 1")
    if args.rate is not None and args.rate <= 0:
        parser.error("--rate must be greater than 0")

    _log(f"Loading {args.input} ...")
    try:
        messages, discarded = load_messages(args.input)
    except OSError as exc:
        print(f"Failed to read {args.input}: {exc}", file=sys.stderr)
        sys.exit(1)

    total = len(messages)
    if total == 0:
        print("No source=1090 messages found in capture file.", file=sys.stderr)
        sys.exit(1)

    _log(
        f"Loaded {total + discarded:,} messages "
        f"({total:,} source=1090, {discarded:,} discarded)."
    )

    stop_event = threading.Event()

    def _shutdown(_signum, _frame):
        stop_event.set()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    listen_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listen_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        listen_sock.bind((args.bind, args.port))
    except OSError as exc:
        print(f"Failed to bind {args.bind}:{args.port}: {exc}", file=sys.stderr)
        sys.exit(1)
    listen_sock.listen(1)
    listen_sock.settimeout(1.0)

    _log(
        f"Listening on {args.bind}:{args.port} - point the receiver's sources "
        f"config here with source tag 1090. Ctrl+C to exit."
    )

    try:
        _serve(listen_sock, messages, args.mode, stop_event, args.loop, args.rate)
    finally:
        listen_sock.close()

    _log("Exiting.")


if __name__ == "__main__":
    main()
