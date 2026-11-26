#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

HOST_VALUE="${HOST:-0.0.0.0}"
PORT_VALUE="${PORT:-8000}"
DB_VALUE="${GREENBACK_DB:-./greenback.sqlite3}"
CHANNEL_VALUE="${GREENBACK_CHANNEL_BASE:-http://127.0.0.1:8412}"

exec python3 server.py \
  --host "$HOST_VALUE" \
  --port "$PORT_VALUE" \
  --db "$DB_VALUE" \
  --channel-base "$CHANNEL_VALUE"
