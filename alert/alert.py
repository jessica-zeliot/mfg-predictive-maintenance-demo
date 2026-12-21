"""Custom transform: threshold alerts per asset (stands in for the Alert utility).

INPUT_TOPIC (default mills.bearings) -> OUTPUT_TOPIC (default mills.alerts)

Groups records by ALERT_GROUP_BY (asset_key) and raises an alert when
ALERT_FIELD (health_ratio) > ALERT_THRESHOLD (1.5) has held for
ALERT_DURATION_S wall seconds (0 = on the first reading). It clears when
the value drops back to or below the threshold. A record whose state is
NO_SIGNAL ends an open alert as "signal_lost" (the bearing has failed).

Each alert record:
  {"alert": "bearing_health", "state": "raised" | "cleared" | "signal_lost",
   "asset_key", "asset_label", "site", "field", "value", "threshold",
   "ts" (plant time of the reading), "raised_ts", "duration_h", "rule"}
"""
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_env import dumps, ensure_topics, env, kafka_conf, topics  # noqa: E402

IN = topics("INPUT_TOPIC", "INPUT_TOPICS", default="mills.bearings")
OUT = env("OUTPUT_TOPIC", "ALERT_TOPIC", default="mills.alerts").split(",")[0].strip()
GROUP = env("CONSUMER_GROUP", "KAFKA_CONSUMER_GROUP", default="mills-alert")
GROUP_BY = env("ALERT_GROUP_BY", default="asset_key")
FIELD = env("ALERT_FIELD", default="health_ratio")
THRESHOLD = float(env("ALERT_THRESHOLD", default="1.5"))
DURATION_S = float(env("ALERT_DURATION_S", default="0"))
RULE = f"{FIELD} > {THRESHOLD:g}" + (f" for {DURATION_S:g}s" if DURATION_S else "")

groups = {}   # key -> {"since": wall time condition began, "open": raised record or None, "last_ts": plant ts}


def evaluate(r, now=None):
    """Return an alert record to publish, or None."""
    now = time.time() if now is None else now
    key = r.get(GROUP_BY)
    if key is None:
        return None
    g = groups.setdefault(key, {"since": None, "open": None, "last_ts": None})
    ts = r.get("ts")
    # The replay started over (plant time went backwards): forget this group.
    if g["last_ts"] and ts and ts < g["last_ts"] - 6 * 3600 * 1000:
        g.update(since=None, open=None)
    g["last_ts"] = ts

    def alert(state):
        rec = {"alert": "bearing_health", "state": state, "rule": RULE,
               "asset_key": key, "asset_label": r.get("asset_label"), "site": r.get("site"),
               "field": FIELD, "value": r.get(FIELD), "threshold": THRESHOLD, "ts": ts,
               "emitted_at": int(now * 1000)}
        if g["open"]:
            rec["raised_ts"] = g["open"]["ts"]
            if ts and g["open"]["ts"]:
                rec["duration_h"] = round((ts - g["open"]["ts"]) / 3600e3, 2)
        return rec

    if r.get("state") == "NO_SIGNAL":
        g["since"] = None
        if g["open"]:
            out = alert("signal_lost")
            g["open"] = None
            return out
        return None

    try:
        value = float(r.get(FIELD))
    except (TypeError, ValueError):
        return None
    if value > THRESHOLD:
        if g["since"] is None:
            g["since"] = now
        if not g["open"] and now - g["since"] >= DURATION_S:
            out = alert("raised")
            g["open"] = out
            return out
    else:
        g["since"] = None
        if g["open"]:
            out = alert("cleared")
            g["open"] = None
            return out
    return None


def main():
    from confluent_kafka import Consumer, Producer

    ensure_topics(IN + [OUT])
    cons = Consumer(kafka_conf(**{"group.id": GROUP, "auto.offset.reset": "latest",
                                  "enable.auto.commit": True}))
    cons.subscribe(IN)
    prod = Producer(kafka_conf(**{"linger.ms": 10, "acks": "1"}))
    print(f"alert: {IN} -> {OUT}  rule: {RULE}, group by {GROUP_BY}", flush=True)
    while True:
        msg = cons.poll(0.5)
        if msg is None or msg.error():
            prod.poll(0)
            continue
        try:
            out = evaluate(json.loads(msg.value()))
        except ValueError:
            continue
        if out:
            prod.produce(OUT, dumps(out), key=str(out["asset_key"]).encode())
            print(f'alert: {out["state"]} {out["asset_key"]} {FIELD}={out["value"]}', flush=True)
        prod.poll(0)


if __name__ == "__main__":
    main()
