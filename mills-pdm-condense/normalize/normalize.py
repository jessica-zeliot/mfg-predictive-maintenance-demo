"""Custom transform: normalize both mills into one bearing-health schema.

INPUT_TOPIC (default mills.raw; comma-separated list allowed)
  -> OUTPUT_TOPIC (default mills.bearings)

Recognizes each mill's native format and maps it onto one record:

  Mill A  ent.vibration.v3   asset_id, epoch ms, g
  Mill B  legacy historian   TagPath, "MM/DD/YYYY hh:mm:ss AM PST", m/s^2

and adds the condition indicators the Alert utility works on:

  baseline_rms_g   median RMS of the asset's first BASELINE_N readings
  rms_ratio        this reading / baseline
  health_ratio     lowest rms_ratio over the last SUSTAIN_MIN plant minutes,
                   so one noisy reading can't raise an alarm on its own
  state            OK | WARNING | CRITICAL | NO_SIGNAL

Thresholds: WARN_RATIO (1.5) and CRIT_RATIO (2.5). A raised state clears
only below CLEAR_FACTOR times its threshold; the default 0 latches it, the
way a reliability team keeps a defective bearing flagged until it is
replaced (vibration on a spalled race can dip before the final failure). The Alert utility should
use the same warning threshold on health_ratio.
"""
import json
import os
import statistics
import sys
import time
from collections import deque
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_env import dumps, ensure_topics, env, kafka_conf, topics  # noqa: E402

G = 9.80665
IN = topics("INPUT_TOPIC", "INPUT_TOPICS", default="mills.raw")
OUT = env("OUTPUT_TOPIC", "OUTPUT_TOPICS", default="mills.bearings").split(",")[0].strip()
GROUP = env("CONSUMER_GROUP", "KAFKA_CONSUMER_GROUP", default="mills-normalize")
BASELINE_N = int(env("BASELINE_N", default="24"))
SUSTAIN_MIN = float(env("SUSTAIN_MIN", default="60"))
WARN = float(env("WARN_RATIO", default="1.5"))
CRIT = float(env("CRIT_RATIO", default="2.5"))
CLEAR = float(env("CLEAR_FACTOR", default="0"))  # 0 = latch until replay resets

SITES = {
    "MILL-A": {"site_name": "Mill A", "site_detail": "Enterprise standard site", "line": "PM2 dryer section"},
    "MILL-B": {"site_name": "Mill B", "site_detail": "Washington mill (newly acquired)", "line": "PM5 dryer section"},
}


class Asset:
    def __init__(self):
        self.first = []           # RMS readings used for the baseline
        self.baseline = None
        self.recent = deque()     # (ts_ms, ratio)
        self.last_ts = None
        self.state = "LEARNING"


assets = {}


def from_mill_a(r):
    v = r.get("vibration") or {}
    a = r["asset_id"]
    return {
        "site": "MILL-A", "asset": a, "bearing": int(a.rsplit("-", 1)[-1]),
        "ts": int(r["event_time"]),
        "rms_g": float(v["rms_g"]), "peak_g": float(v["peak_g"]),
        "kurtosis": float(v["kurtosis"]), "signal_ok": True,
        "src_format": "ent.vibration.v3 (g, epoch ms)",
    }


def from_mill_b(r):
    tag = r["TagPath"]
    ts = datetime.strptime(r["Timestamp"].replace(" PST", " -0800"), "%m/%d/%Y %I:%M:%S %p %z")
    brg = tag.rsplit("/", 1)[-1]           # BRG_01_DE
    return {
        "site": "MILL-B", "asset": tag, "bearing": int(brg.split("_")[1]),
        "ts": int(ts.timestamp() * 1000),
        "rms_g": round(float(r["AccelRMS_mps2"]) / G, 4),
        "peak_g": round(float(r["AccelPk_mps2"]) / G, 3),
        "kurtosis": float(r["Kurt"]), "signal_ok": r.get("Quality") == "GOOD",
        "src_format": "historian tags (m/s², local PST)",
    }


def normalize(r):
    if r.get("schema", "").startswith("ent.vibration"):
        rec = from_mill_a(r)
    elif "TagPath" in r:
        rec = from_mill_b(r)
    else:
        return None
    key = f'{rec["site"]}|{rec["asset"]}'
    a = assets.get(key)
    # A replay that starts over moves plant time backwards: start fresh.
    if a is None or (a.last_ts and rec["ts"] < a.last_ts - 6 * 3600 * 1000):
        a = assets[key] = Asset()
    a.last_ts = rec["ts"]

    ratio = health = None
    state = "LEARNING"
    if not rec["signal_ok"]:
        state = "NO_SIGNAL"
    elif a.baseline is None:
        a.first.append(rec["rms_g"])
        if len(a.first) >= BASELINE_N:
            a.baseline = statistics.median(a.first)
    if a.baseline and rec["signal_ok"]:
        ratio = rec["rms_g"] / a.baseline
        a.recent.append((rec["ts"], ratio))
        while a.recent and a.recent[0][0] < rec["ts"] - SUSTAIN_MIN * 60000:
            a.recent.popleft()
        health = min(x for _, x in a.recent) if len(a.recent) >= 3 else None
        # Hysteresis: once raised, a state holds until health falls well
        # below its threshold, so the alarm doesn't flap.
        h, prev = health or 0.0, a.state
        if h >= CRIT or (prev == "CRITICAL" and h >= CRIT * CLEAR):
            state = "CRITICAL"
        elif h >= WARN or (prev in ("WARNING", "CRITICAL") and h >= WARN * CLEAR):
            state = "WARNING"
        else:
            state = "OK"
    a.state = state

    rec.update(SITES[rec["site"]])
    rec.update({
        "asset_key": key,
        "asset_label": f'{SITES[rec["site"]]["site_name"]} · bearing {rec["bearing"]}',
        "baseline_rms_g": round(a.baseline, 4) if a.baseline else None,
        "rms_ratio": round(ratio, 3) if ratio is not None else None,
        "health_ratio": round(health, 3) if health is not None else 0.0,
        "state": state,
        "proc_ts": int(time.time() * 1000),
        "raw": r,
    })
    return key, rec


def main():
    from confluent_kafka import Consumer, Producer

    ensure_topics(IN + [OUT])
    cons = Consumer(kafka_conf(**{"group.id": GROUP, "auto.offset.reset": "latest",
                                  "enable.auto.commit": True}))
    cons.subscribe(IN)
    prod = Producer(kafka_conf(**{"linger.ms": 10, "acks": "1"}))
    print(f"normalize: {IN} -> {OUT}", flush=True)
    n = 0
    while True:
        msg = cons.poll(0.5)
        if msg is None or msg.error():
            prod.poll(0)
            continue
        try:
            out = normalize(json.loads(msg.value()))
        except (ValueError, KeyError, TypeError) as e:
            print(f"normalize: skipped bad record: {e}", flush=True)
            continue
        if out:
            prod.produce(OUT, dumps(out[1]), key=out[0].encode())
            n += 1
            if n % 200 == 0:
                print(f"normalize: {n} records", flush=True)
        prod.poll(0)


if __name__ == "__main__":
    main()
