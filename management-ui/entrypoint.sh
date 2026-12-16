#!/bin/sh
set -e

# $$ becomes nginx after the exec below, so uvicorn exiting stops the
# container and lets Docker's restart policy bring both back.
(uvicorn main:app --host 127.0.0.1 --port 8000 || true; kill -TERM $$) &

exec nginx -g "daemon off;"
