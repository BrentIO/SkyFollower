#!/bin/sh
# Usage: ./run.sh <capture under tools/> <mode> [--loop N] [--rate N] [--port N]
set -eu

if [ "$#" -lt 2 ]; then
    echo "Usage: $0 <capture under tools/> <relative|stress> [--loop N] [--rate N] [--port N]" >&2
    exit 1
fi

TOOLS_DIR="$(cd "$(dirname "$0")/.." && pwd)"
CAPTURE="$1"
MODE="$2"
shift 2

PORT=30002
PREV=""
for ARG in "$@"; do
    [ "$PREV" = "--port" ] && PORT="$ARG"
    PREV="$ARG"
done

exec docker run --rm -it \
    -p "$PORT:$PORT" \
    -v "$TOOLS_DIR":/tools:ro \
    -w /tools/tcp-traffic-replayer \
    python:3.12-slim \
    python -u main.py --input "/tools/$CAPTURE" --mode "$MODE" --port "$PORT" "$@"
