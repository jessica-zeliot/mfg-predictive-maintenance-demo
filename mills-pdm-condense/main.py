"""One image, one Condense application per role. Set APP in the ENVs panel:

  APP=replay     Input Connector   two-mill sensor replay      -> mills.raw
  APP=normalize  Transform         mills.raw                   -> mills.bearings
  APP=dashboard  Output Connector  mills.bearings, mills.alerts -> web page on :8080
                                   (turn on Expose HTTP(s) Server before publishing)
"""
import os
import runpy
import sys

ROLES = {"replay": "replay/replay.py", "normalize": "normalize/normalize.py",
         "dashboard": "dashboard/server.py"}

if __name__ == "__main__":
    role = (os.getenv("APP") or (sys.argv[1] if len(sys.argv) > 1 else "")).strip()
    if role not in ROLES:
        sys.exit(f"Set APP to one of: {', '.join(ROLES)}")
    print(f"[main] starting {role}", flush=True)
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ROLES[role])
    runpy.run_path(path, run_name="__main__")
