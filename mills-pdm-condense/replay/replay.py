"""Two-mill bearing sensor replay (stands in for the plants' edge gateways).

Replays the NASA IMS bearing run-to-failure data as live sensor streams
from two paper mills, each in its own native format:

* Mill A (enterprise standard site): IMS test 1, first 164 hours. All four
  bearings stay healthy. JSON with snake_case fields, acceleration in g,
  epoch-millisecond UTC timestamps.
* Mill B (newly acquired Washington mill, legacy historian): IMS test 2.
  Bearing 1 develops an outer-race defect and fails at hour ~163.5.
  Historian-style tag paths, acceleration in m/s^2, local Pacific time
  strings, quality codes.

Plant time runs SECONDS_PER_PLANT_HOUR wall seconds per plant hour, starting
at START_HOUR into the run. When the data ends the replay starts over.

ENVs
  OUTPUT_TOPIC      topic for both mills (default mills.raw)
  OUTPUT_TOPIC_B    optional: send Mill B to its own topic instead
  START_HOUR        default 90   (Mill B's warning comes at about hour 117)
  SECONDS_PER_PLANT_HOUR  default 10  (whole run then takes about 12 minutes)
  LOOP              1 (default) to restart at the end
"""
import csv
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_env import dumps, ensure_topics, env, kafka_conf  # noqa: E402

G = 9.80665
DATA = Path(__file__).resolve().parent / "data"
TOPIC_A = env("OUTPUT_TOPIC", "OUTPUT_TOPICS", default="mills.raw").split(",")[0].strip()
TOPIC_B = env("OUTPUT_TOPIC_B", default=TOPIC_A)
START_HOUR = float(env("START_HOUR", default="90"))
SPH = float(env("SECONDS_PER_PLANT_HOUR", default="10"))
LOOP = env("LOOP", default="1") == "1"
# Plant clock anchor: hour 0 of the run. Fixed so restarts line up.
ANCHOR = datetime.fromisoformat(env("PLANT_EPOCH", default="2026-12-07T06:00:00+00:00"))
PACIFIC = timezone(timedelta(hours=-8), "PST")

MILL_A_ASSETS = {1: "PM2-DRYER-BRG-1", 2: "PM2-DRYER-BRG-2",
                 3: "PM2-DRYER-BRG-3", 4: "PM2-DRYER-BRG-4"}
MILL_B_TAGS = {1: "WA01/PM5/DRYER/BRG_01_DE", 2: "WA01/PM5/DRYER/BRG_02_NDE",
               3: "WA01/PM5/DRYER/BRG_03_DE", 4: "WA01/PM5/DRYER/BRG_04_NDE"}


def load(name):
    with open(DATA / name) as f:
        return [(float(r["plant_hour"]), int(r["bearing"]), float(r["rms_g"]),
                 float(r["peak_g"]), float(r["kurtosis"])) for r in csv.DictReader(f)]


def mill_a(h, b, rms, pk, k):
    ts = ANCHOR + timedelta(hours=h)
    return TOPIC_A, "MILL-A|" + MILL_A_ASSETS[b], {
        "schema": "ent.vibration.v3",
        "site_id": "MILL-A",
        "asset_id": MILL_A_ASSETS[b],
        "event_time": int(ts.timestamp() * 1000),
        "vibration": {"rms_g": rms, "peak_g": pk, "kurtosis": k},
    }


def mill_b(h, b, rms, pk, k):
    ts = (ANCHOR + timedelta(hours=h)).astimezone(PACIFIC)
    return TOPIC_B, MILL_B_TAGS[b], {
        "TagPath": MILL_B_TAGS[b],
        "Timestamp": ts.strftime("%m/%d/%Y %I:%M:%S %p PST"),
        "AccelRMS_mps2": round(rms * G, 4),
        "AccelPk_mps2": round(pk * G, 3),
        "Kurt": k,
        "Quality": "GOOD" if rms > 0.005 else "BAD_NO_SIGNAL",
    }


def main():
    from confluent_kafka import Producer

    events = [(r[0], mill_a, r) for r in load("mill_a_ims_test1.csv")]
    events += [(r[0], mill_b, r) for r in load("mill_b_ims_test2.csv")]
    events.sort(key=lambda e: e[0])
    end_hour = events[-1][0]
    ensure_topics([TOPIC_A, TOPIC_B])
    prod = Producer(kafka_conf(**{"linger.ms": 20, "acks": "1"}))
    print(f"replay: {len(events)} readings, hours {START_HOUR}..{end_hour:.1f}, "
          f"{SPH}s per plant hour -> {TOPIC_A}" + (f" + {TOPIC_B}" if TOPIC_B != TOPIC_A else ""),
          flush=True)
    while True:
        t0 = time.time()
        for h, fmt, row in events:
            if h < START_HOUR:
                continue
            wait = t0 + (h - START_HOUR) * SPH - time.time()
            if wait > 0:
                prod.poll(0)
                time.sleep(wait)
            topic, key, val = fmt(*row)
            prod.produce(topic, dumps(val), key=key.encode())
            prod.poll(0)
        prod.flush(10)
        print("replay: reached end of data", flush=True)
        if not LOOP:
            return
        time.sleep(max(5.0, 3 * SPH))
        print("replay: starting over", flush=True)


if __name__ == "__main__":
    main()
