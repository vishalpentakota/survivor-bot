#!/usr/bin/env bash
# Deployable outer scheduled tick launcher (/opt/data/scripts/survivor_tick.sh).
# Preserves outer launcher semantics targeting the live inner tick script
# (/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh) with self-target protection.
TARGET="/opt/data/Projects/Survivor-bot/scripts/survivor_tick.sh"
SCRIPT_DIR="$(cd -P -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SELF="$SCRIPT_DIR/$(basename -- "${BASH_SOURCE[0]}")"
if [[ "$SELF" == "$TARGET" || "$SELF" -ef "$TARGET" ]]; then
  echo "ERROR: $SELF cannot exec itself ($TARGET). Invoke the outer launcher or real inner tick script." >&2
  exit 2
fi
# Best-effort, non-blocking, tick-start external heartbeat (optional, no-payload).
# Fires at scheduled tick START even when disarmed; detached in background with no
# synchronous URL-file stat, Python startup, file read, or waitpid before exec;
# never delays tick, never alters exit status, and never passes secret URLs in
# argv/stdout/stderr/logs.
DEFAULT_HEARTBEAT_URL_FILE="/opt/data/Projects/Survivor-bot/survivor-cloud-migration/app/.watchdog_ping_url"
if [[ "${SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE+x}" == "x" ]]; then
  DEFAULT_HEARTBEAT_URL_FILE="$SURVIVOR_TICK_HEARTBEAT_DEFAULT_URL_FILE"
fi
if [[ "${SURVIVOR_TICK_HEARTBEAT_URL_FILE+x}" == "x" ]]; then
  HEARTBEAT_URL_FILE="$SURVIVOR_TICK_HEARTBEAT_URL_FILE"
else
  HEARTBEAT_URL_FILE="$DEFAULT_HEARTBEAT_URL_FILE"
fi
if [[ -n "$HEARTBEAT_URL_FILE" ]]; then
  HEARTBEAT_HELPER="${SURVIVOR_HEARTBEAT_HELPER:-$SCRIPT_DIR/survivor_tick_heartbeat.py}"
  HEARTBEAT_PYTHON="${SURVIVOR_HEARTBEAT_PYTHON:-python3}"
  if [[ -n "$HEARTBEAT_HELPER" ]]; then
    (
      trap '' HUP
      {
        if [[ ! -L "$HEARTBEAT_URL_FILE" && -f "$HEARTBEAT_URL_FILE" && ! -L "$HEARTBEAT_HELPER" && -f "$HEARTBEAT_HELPER" ]]; then
          exec "$HEARTBEAT_PYTHON" -B "$HEARTBEAT_HELPER" --foreground
        fi
      } </dev/null >/dev/null 2>&1 &
    ) </dev/null >/dev/null 2>&1
  fi
fi
exec bash "$TARGET" "$@"
