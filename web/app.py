"""The interactive interface. Reads everything from MongoDB and writes only the visitor's settings."""
import os
import threading
import time
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from flask import Flask, jsonify, render_template, request
from flask.json.provider import DefaultJSONProvider
from pymongo import DESCENDING, MongoClient

db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"), tz_aware=True)[os.getenv("MONGO_DB", "sea_within")]
app = Flask(__name__)


class Json(DefaultJSONProvider):
    sort_keys = False  # tables keep the column order of their query

    @staticmethod
    def default(value):
        if isinstance(value, datetime):
            return int(value.timestamp() * 1000)
        if isinstance(value, ObjectId):
            return str(value)
        return DefaultJSONProvider.default(value)


app.json = Json(app)

# name -> (lowest, highest) value a visitor may choose
LIMITS = {"event_rate": (0, 10_000), "epsilon": (0.0002, 0.05), "threshold_low": (0.0, 0.95),
          "threshold_high": (0.05, 1.0), "co2_limit": (500, 1500)}
LEVELS = {"soft_blue", "blue_purple", "bright_purple"}
SCENARIO_SECONDS = 60


def now() -> datetime:
    return datetime.now(timezone.utc)


def newest(name: str, query: dict, sort: str, limit: int, fields: dict | None = None) -> list[dict]:
    return list(db[name].find(query, fields).sort(sort, DESCENDING).limit(limit))


@app.get("/")
def index():
    return render_template("index.html")


@app.get("/api/live")
def live():
    """Everything that changes every second. Uses (zone_id, window_start) and (device_id, window_start)."""
    zone, device = request.args.get("zone", "atrium"), request.args.get("device", "dev_01")
    t = now()
    # The newest window has only just opened. Show the newest one that is nearly full.
    trend = newest("fashion_trends", {"window_start": {"$lte": t - timedelta(seconds=45)}}, "window_start", 1)
    spaces = {z["_id"]: newest("space_conditions", {"zone_id": z["_id"], "readings": {"$gte": 5}}, "window_start", 1)
              for z in db.zones.find()}
    metrics = {}
    for q in ("producer", "trends", "latency-fashion_events", "archive-fashion_events"):
        found = newest("pipeline_metrics", {"query": q}, "ts", 1, {"_id": 0})
        metrics[q] = found[0] if found else None
    dropped = list(db.pipeline_metrics.aggregate([
        {"$match": {"query": "trends", "ts": {"$gte": t - timedelta(minutes=5)}}},
        {"$group": {"_id": None, "n": {"$sum": "$dropped_late"}}}]))
    return jsonify(
        now=t,
        settings=db.control.find_one({"_id": "settings"}),
        scenarios=db.control.find_one({"_id": "scenarios"}),
        batch=db.control.find_one({"_id": "batch_status"}),
        trend=trend[0] if trend else None,
        zones={z: rows[0] for z, rows in spaces.items() if rows},
        capacity={z["_id"]: z["capacity"] for z in db.zones.find()},
        zone_history=newest("space_conditions", {"zone_id": zone, "readings": {"$gte": 5}}, "window_start", 60)[::-1],
        devices=list(db.devices.find().sort("_id")),
        device_history=newest("activation_states", {"device_id": device, "readings": {"$gte": 5}}, "window_start", 60)[::-1],
        commands={c["_id"]: c for c in db.design_commands.find()},
        history=newest("command_history", {}, "issued_at", 12, {"_id": 0}),
        accuracy=newest("sketch_audits", {}, "window_start", 45)[::-1],
        metrics=metrics, dropped_late=dropped[0]["n"] if dropped else 0)


@app.get("/api/insights")
def insights():
    return jsonify({d["_id"]: d for d in db.batch_insights.find()})


@app.get("/api/garment/<garment_id>")
def garment(garment_id: str):
    """Exact numbers for one garment in the last ten minutes. Uses the (garment_id, ts) index."""
    info = db.garments.find_one({"_id": garment_id})
    if not info:
        return jsonify(error="No garment has this ID. IDs look like grm_blue_000008."), 404
    rows = db.fashion_events.aggregate([
        {"$match": {"garment_id": garment_id, "ts": {"$gte": now() - timedelta(minutes=10)}}},
        {"$group": {"_id": "$event_type", "n": {"$sum": 1}}}])
    return jsonify(info=info, events={r["_id"]: r["n"] for r in rows})


@app.post("/api/settings")
def settings():
    body, update = request.get_json(), {}
    for name, value in body.items():
        if name in LIMITS and isinstance(value, (int, float)):
            low, high = LIMITS[name]
            update[name] = max(low, min(high, value))
        elif name == "override" and db.devices.find_one({"_id": value.get("device")}):
            level = value.get("level")
            update[f"garment_overrides.{value['device']}"] = level if level in LEVELS else None
        else:
            return jsonify(error=f"Unknown setting: {name}"), 400
    current = db.control.find_one({"_id": "settings"}) | update
    if current["threshold_low"] >= current["threshold_high"]:
        return jsonify(error="The lower threshold must stay below the upper one."), 400
    db.control.update_one({"_id": "settings"}, {"$set": update})
    return jsonify(ok=True)


@app.post("/api/scenario")
def scenario():
    body = request.get_json()
    kind, target = body.get("kind"), body.get("target", "")
    known = {"surge": "zones", "activation": "devices", "trend": "garments"}
    if kind not in known or not db[known[kind]].find_one({"_id": target}):
        return jsonify(error="Unknown zone, wearer or garment."), 400
    db.control.update_one({"_id": "scenarios"},
                          {"$set": {kind: {"target": target, "until": time.time() + SCENARIO_SECONDS}}}, upsert=True)
    return jsonify(ok=True)


@app.post("/api/batch")
def batch():
    """Spark checks this value every second and starts the batch job when it has changed."""
    db.control.update_one({"_id": "settings"}, {"$set": {"batch_requested_at": int(time.time() * 1000)}})
    return jsonify(ok=True)


# ---------------------------------------------------------------- live check of the sketch

def audit_window(window: dict) -> dict:
    """Counts the raw events of one closed window exactly, without Spark, and compares."""
    span = {"$gte": window["window_start"], "$lt": window["window_end"]}
    began = time.perf_counter()
    exact_top = [r["_id"] for r in db.fashion_events.aggregate([
        {"$match": {"ts": span}}, {"$group": {"_id": "$garment_id", "n": {"$sum": 1}}},
        {"$sort": {"n": -1, "_id": 1}}, {"$limit": 10}])]
    exact_ms = (time.perf_counter() - began) * 1000
    names = [g["name"] for g in window["top_garments"]]
    exact = {r["_id"]: r["n"] for r in db.fashion_events.aggregate([
        {"$match": {"garment_id": {"$in": names}, "ts": span}}, {"$group": {"_id": "$garment_id", "n": {"$sum": 1}}}])}
    rows = [{"garment_id": g["name"], "estimate": g["count"], "exact": exact.get(g["name"], 0)} for g in window["top_garments"]]
    # Relative to all ten together. A rare garment that entered by mistake has an exact count
    # near zero, so an average of ten separate percentages would say nothing useful.
    over, total = sum(r["estimate"] - r["exact"] for r in rows), sum(r["exact"] for r in rows)
    return {"_id": window["_id"], "window_start": window["window_start"], "window_end": window["window_end"],
            "rows": rows, "overcount_pct": 100 * over / max(1, total), "mean_overcount": over / max(1, len(rows)),
            "same_top10": len(set(names) & set(exact_top)), "total_events": window["total_events"],
            "sketch": window["sketch"], "exact_ms": exact_ms}


def auditor() -> None:
    while True:
        try:
            # 35 s after its end a window is past the 20 s watermark and its events are stored.
            closed = {"window_end": {"$lte": now() - timedelta(seconds=35), "$gte": now() - timedelta(minutes=3)}}
            for w in db.fashion_trends.find(closed).sort("window_start", 1):
                if not db.sketch_audits.find_one({"_id": w["_id"]}):
                    db.sketch_audits.insert_one(audit_window(w))
        except Exception as e:  # keep checking after a short database interruption
            print("audit failed:", e)
        time.sleep(4)


if __name__ == "__main__":
    from waitress import serve
    db.sketch_audits.create_index([("window_start", DESCENDING)], expireAfterSeconds=7 * 86_400)
    threading.Thread(target=auditor, daemon=True).start()
    print("open http://localhost:8080")
    serve(app, host="0.0.0.0", port=8080, threads=8)
