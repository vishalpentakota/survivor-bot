#!/usr/bin/env bash
# Thin wrapper: real script lives in /opt/data/Projects/Survivor-bot/scripts/
TARGET="/opt/data/Projects/Survivor-bot/scripts/survivor_reconcile.sh"
SELF="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/$(basename -- "${BASH_SOURCE[0]}")"
if [[ "$SELF" == "$TARGET" ]]; then
  echo "ERROR: $SELF is a thin wrapper stub and cannot exec itself. Deploy or invoke the real host script." >&2
  exit 2
fi
exec bash "$TARGET" "$@"
