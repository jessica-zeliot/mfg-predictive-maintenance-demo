"""Bearing-health board: the application end of the Condense pipeline.

Takes normalized records (mills.bearings) and alerts (mills.alerts) in
either of two ways, whichever the workspace allows:

  1. POST /ingest   from a Condense HTTPS output connector (one connector per
                    topic; a JSON object or a JSON array per request)
  2. Kafka          set KAFKA_BROKERS, KAFKA_USERNAME, KAFKA_PASSWORD and the
                    board consumes BEARINGS_TOPIC and ALERTS_TOPIC directly
                    (the usual way on Condense: deploy as an Output Connector
                    with Expose HTTP(s) Server on PORT)

The page is served under a sub-path on Condense (the Ingress Path), so every
URL in it is relative.

Serves the board at / and a server-sent event stream at /events.

ENVs: PORT (8080), INGEST_TOKEN (optional shared secret: the connector sends
?token=... or an X-Ingest-Token header), BEARINGS_TOPIC, ALERTS_TOPIC,
REPLAY_SECONDS_PER_PLANT_HOUR (label only), UNPLANNED_OUTAGE_H and
PLANNED_SWAP_H (downtime-avoided assumptions shown on the board).
"""
import asyncio
import json
import os
import sys
import threading
import time
import uuid
from collections import deque
from pathlib import Path

from aiohttp import web

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from kafka_env import ensure_topics, env, kafka_conf  # noqa: E402

STATIC = Path(__file__).resolve().parent / "static"
PORT = int(env("PORT", default="8080"))
TOKEN = env("INGEST_TOKEN", default="")
BEARINGS_TOPIC = env("BEARINGS_TOPIC", default="mills.bearings")
ALERTS_TOPIC = env("ALERTS_TOPIC", default="mills.alerts")  # written by APP=alert
CONFIG = {
    "seconds_per_plant_hour": float(env("REPLAY_SECONDS_PER_PLANT_HOUR", default="10")),
    "unplanned_outage_h": float(env("UNPLANNED_OUTAGE_H", default="36")),
    "planned_swap_h": float(env("PLANNED_SWAP_H", default="6")),
}

lock = threading.Lock()
S = {}


def reset():
    S.update({
        "assets": {},          # asset_key -> latest record (minus raw)
        "history": {},         # asset_key -> deque[(ts, health_ratio, rms_g)]
        "raw": {},             # site -> latest raw payload as received
        "first_warning": {},   # asset_key -> plant ts of first WARNING
        "failure": {},         # asset_key -> plant ts the signal went dead after a warning
        "alerts": deque(maxlen=40),
        "counts": {"records": 0, "alerts": 0, "by_site": {}},
        "plant_ts": None,
        "last_rx": None,
    })


reset()


def on_bearing(r):
    key = r.get("asset_key") or f'{r.get("site")}|{r.get("asset")}'
    ts = r.get("ts")
    with lock:
        if S["plant_ts"] and ts and ts < S["plant_ts"] - 6 * 3600 * 1000:
            reset()            # the replay started over
        S["plant_ts"] = max(S["plant_ts"] or 0, ts or 0)
        S["last_rx"] = time.time()
        S["counts"]["records"] += 1
        bs = S["counts"]["by_site"]
        bs[r.get("site")] = bs.get(r.get("site"), 0) + 1
        if "raw" in r:
            S["raw"][r.get("site")] = {"payload": r["raw"], "src_format": r.get("src_format")}
        rec = {k: v for k, v in r.items() if k != "raw"}
        prev = S["assets"].get(key, {}).get("state")
        S["assets"][key] = rec
        h = S["history"].setdefault(key, deque(maxlen=1200))
        h.append((ts, r.get("health_ratio") or 0, r.get("rms_g")))
        st = r.get("state")
        if st in ("WARNING", "CRITICAL") and key not in S["first_warning"]:
            S["first_warning"][key] = ts
        if st == "NO_SIGNAL" and key in S["first_warning"] and key not in S["failure"]:
            S["failure"][key] = ts
        if st != prev and st in ("WARNING", "CRITICAL", "NO_SIGNAL") and prev not in (None, "LEARNING"):
            S["alerts"].appendleft({"source": "state", "asset_key": key,
                                    "label": r.get("asset_label"), "state": st, "from": prev,
                                    "ts": ts, "health_ratio": r.get("health_ratio")})


def on_alert(r):
    # From APP=alert (or a prebuilt Alert utility, whose format may differ).
    with lock:
        if r.get("state", "raised") == "raised":
            S["counts"]["alerts"] += 1
        S["alerts"].appendleft({"source": "alert_utility", "ts": r.get("ts") or S["plant_ts"],
                                "rx": int(time.time() * 1000), "payload": r})


def route(obj, hint=None):
    items = obj if isinstance(obj, list) else [obj]
    for it in items:
        if isinstance(it, str):
            try:
                it = json.loads(it)
            except ValueError:
                continue
        if not isinstance(it, dict):
            continue
        # Some connectors wrap the record: {"value": {...}} / {"data": {...}}
        inner = it.get("value") or it.get("data") or it.get("payload")
        if isinstance(inner, str):
            try:
                inner = json.loads(inner)
            except ValueError:
                inner = None
        if isinstance(inner, dict) and "asset_key" in inner and "asset_key" not in it:
            it = inner
        if hint == "alerts":
            on_alert(it)
        elif "health_ratio" in it and "asset_key" in it and hint != "alerts":
            on_bearing(it)
        else:
            on_alert(it)


def snapshot():
    with lock:
        return {
            "config": CONFIG,
            "plant_ts": S["plant_ts"],
            "last_rx": S["last_rx"],
            "now": time.time(),
            "assets": S["assets"],
            "history": {k: list(v)[-400:] for k, v in S["history"].items()},
            "raw": S["raw"],
            "first_warning": S["first_warning"],
            "failure": S["failure"],
            "alerts": list(S["alerts"]),
            "counts": S["counts"],
        }


async def ingest(request):
    if TOKEN and TOKEN not in (request.query.get("token"), request.headers.get("X-Ingest-Token")):
        return web.json_response({"error": "bad token"}, status=401)
    try:
        body = await request.json()
    except ValueError:
        text = await request.text()
        body = [json.loads(line) for line in text.splitlines() if line.strip()]
    route(body, request.match_info.get("kind"))
    return web.json_response({"ok": True})


async def events(request):
    resp = web.StreamResponse(headers={"Content-Type": "text/event-stream",
                                       "Cache-Control": "no-cache",
                                       "X-Accel-Buffering": "no"})  # stop the ingress buffering it
    await resp.prepare(request)
    try:
        while True:
            await resp.write(f"data: {json.dumps(snapshot())}\n\n".encode())
            await asyncio.sleep(1.0)
    except (ConnectionResetError, asyncio.CancelledError):
        pass
    return resp


async def state(_):
    return web.json_response(snapshot())


async def index(_):
    return web.FileResponse(STATIC / "index.html")


def kafka_loop():
    from confluent_kafka import Consumer
    ensure_topics([BEARINGS_TOPIC, ALERTS_TOPIC])
    cons = Consumer(kafka_conf(**{"group.id": f"mills-board-{uuid.uuid4().hex[:6]}",
                                  "auto.offset.reset": "latest"}))
    cons.subscribe([BEARINGS_TOPIC, ALERTS_TOPIC])
    print(f"board: consuming {BEARINGS_TOPIC}, {ALERTS_TOPIC}", flush=True)
    while True:
        m = cons.poll(0.5)
        if m is None or m.error():
            continue
        try:
            route(json.loads(m.value()), "alerts" if m.topic() == ALERTS_TOPIC else "bearings")
        except ValueError:
            pass


def main():
    if env("KAFKA_BROKERS", "KAFKA_BOOTSTRAP", "KAFKA_BOOTSTRAP_SERVERS", "BOOTSTRAP_SERVERS"):
        threading.Thread(target=kafka_loop, daemon=True).start()
    app = web.Application(client_max_size=8 * 1024 * 1024)
    app.add_routes([web.get("/", index), web.get("/events", events), web.get("/state", state), web.get("/api/state", state),
                    web.post("/ingest", ingest), web.post("/ingest/{kind}", ingest),
                    web.static("/static", STATIC)])
    print(f"board: http://0.0.0.0:{PORT}  (POST /ingest/bearings, /ingest/alerts)", flush=True)
    # Bind every interface so the Condense ingress can reach the page.
    web.run_app(app, host="0.0.0.0", port=PORT, print=None)


if __name__ == "__main__":
    main()
