#!/usr/bin/env python3
"""Read-only Survivor kanban mirror (no_agent cron). Lists only; never modifies tasks."""
import collections
import json
import subprocess
import sys

r = subprocess.run(
    ["hermes", "kanban", "--board", "survivor", "list", "--json"],
    capture_output=True,
    text=True,
    timeout=60,
)
if r.returncode != 0:
    sys.stderr.write("kanban list failed: " + (r.stderr or r.stdout)[:400] + "\n")
    sys.exit(1)
try:
    tasks = json.loads(r.stdout)
except Exception:
    sys.stderr.write("kanban list failed: " + (r.stderr or r.stdout)[:400] + "\n")
    sys.exit(1)
if not isinstance(tasks, list):
    sys.stderr.write("kanban list failed: expected JSON list\n")
    sys.exit(1)

tasks = [t for t in tasks if isinstance(t, dict)]
c = collections.Counter(t.get("status") for t in tasks)
print("SURVIVOR BOARD (read-only mirror)")
print("Counts: " + ", ".join(f"{k}={v}" for k, v in sorted(c.items(), key=lambda kv: str(kv[0]))))
for st in ("running", "ready", "review"):
    for t in tasks:
        if t.get("status") == st:
            print(f"[{st}] {t.get('id', '?')} {str(t.get('title'))[:90]}")
bl = [t for t in tasks if t.get("status") == "blocked"]
if bl:
    print("Blockers:")
    for t in bl:
        print(f"  {t.get('id', '?')} {str(t.get('title'))[:90]}")
done = [t for t in tasks if t.get("status") == "done"]
if done:
    t = max(done, key=lambda item: str(item.get("completed_at") or item.get("updated_at") or ""))
    print(f"Latest done: {t.get('id', '?')} {str(t.get('title'))[:90]}")
print("Safety state: not derivable from board; see probe/preflight jobs.")
