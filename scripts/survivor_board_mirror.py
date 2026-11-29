#!/usr/bin/env python3
"""Read-only Survivor kanban mirror (no_agent cron). Lists only; never modifies tasks."""
import json, subprocess, sys, collections
r = subprocess.run(["hermes", "kanban", "--board", "survivor", "list", "--json"],
                   capture_output=True, text=True, timeout=60)
try:
    tasks = json.loads(r.stdout)
except Exception:
    sys.stderr.write("kanban list failed: " + (r.stderr or r.stdout)[:400] + "\n"); sys.exit(1)
c = collections.Counter(t.get("status") for t in tasks)
print("SURVIVOR BOARD (read-only mirror)")
print("Counts: " + ", ".join(f"{k}={v}" for k, v in sorted(c.items())))
for st in ("running", "ready", "review"):
    for t in tasks:
        if t.get("status") == st:
            print(f"[{st}] {t['id']} {str(t.get('title'))[:90]}")
bl = [t for t in tasks if t.get("status") == "blocked"]
if bl:
    print("Blockers:")
    for t in bl: print(f"  {t['id']} {str(t.get('title'))[:90]}")
done = [t for t in tasks if t.get("status") == "done"]
if done:
    key = lambda t: t.get("completed_at") or t.get("updated_at") or 0
    t = max(done, key=key)
    print(f"Latest done: {t['id']} {str(t.get('title'))[:90]}")
print("Safety state: not derivable from board; see probe/preflight jobs.")
