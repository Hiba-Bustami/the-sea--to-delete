"""The interactive interface. Reads everything from MongoDB and writes only the visitor's settings.

STEP 6 of the pipeline: show results and accept changes.
    in:    results in MongoDB, written by Spark
    out:   a web page (templates/index.html, static/) and the addresses below that start with /api
    back:  sliders and buttons write to the collection "control", which producer and Spark read

The browser never talks to Kafka or Spark. Everything passes through MongoDB.
"""
import os
import threading
import time
from datetime import datetime, timedelta, timezone

from bson import ObjectId
from flask import Flask, jsonify, render_template, request
from flask.json.provider import DefaultJSONProvider
from pymongo import DESCENDING, MongoClient

db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"), tz_aware=True)[os.getenv("MONGO_DB", "sea_within")]
app = Flask(__name__)


class Json(DefaultJSONProvider):
    """JSON has no date type, so dates are sent as milliseconds."""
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


# The newest `limit` documents of a collection. An index on the sort field makes this fast.
def newest(name: str, query: dict, sort: str, limit: int, fields: dict | None = None) -> list[dict]:
    return list(db[name].find(query, fields).sort(sort, DESCENDING).limit(limit))


@app.errorhandler(404)
def not_found(_):
    """If you see this text, the dashboard works and only the address was wrong."""
    return "The Sea Within is running, but this page does not exist. Open the address without anything after the port.", 404


@app.get("/")
def index():
    return render_template("index.html")


def advice(zones: dict, capacity: dict, trend: dict | None, settings: dict) -> list[dict]:
    """Turns the stored results into short statements a store manager can act on."""
    out, batch = [], {d["_id"]: d["rows"] for d in db.batch_insights.find()}
    name = lambda z: z.replace("_", " ")
    share = {z: d["occupancy"]["avg"] / capacity[z] for z, d in zones.items()}

    stale = [z for z in zones if zones[z]["co2_ppm"]["avg"] >= settings["co2_limit"]]
    if stale:
        z = max(stale, key=lambda z: zones[z]["co2_ppm"]["avg"])
        air = batch.get("comfort_and_purchases", [])
        effect = (f" In the last batch run, {air[-1]['purchase_per_100_fittings']:.0f} of 100 fittings led to a purchase at "
                  f"{air[-1]['co2_band']}, and {air[0]['purchase_per_100_fittings']:.0f} at {air[0]['co2_band']}." if len(air) > 1 else "")
        out.append({"title": f"Stale air in the {name(z)}",
                    "detail": f"{zones[z]['co2_ppm']['avg']:,.0f} ppm CO₂.{effect}",
                    "action": f"Ventilation is on boost. Guide visitors to the {name(min(share, key=share.get))}."})
    if share and max(share.values()) >= 0.85:
        z = max(share, key=share.get)
        out.append({"title": f"The {name(z)} is nearly full",
                    "detail": f"{zones[z]['occupancy']['avg']:.0f} people for {capacity[z]} places.",
                    "action": "Send staff there."})
    if trend:
        earlier = newest("fashion_trends", {"window_start": {"$lte": trend["window_start"] - timedelta(minutes=2)}}, "window_start", 1)
        if earlier and earlier[0]["total_events"]:
            old = {g["name"]: g["count"] / earlier[0]["total_events"] for g in earlier[0]["top_garments"]}
            floor = min(old.values(), default=0)  # a garment outside the old top ten had at most this share
            gains = {g["name"]: g["count"] / trend["total_events"] - old.get(g["name"], floor) for g in trend["top_garments"]}
            best = max(gains, key=gains.get, default=None)
            if best and gains[best] > 0.01:
                now_share = gains[best] + old.get(best, floor)
                out.append({"title": f"{best} is rising", "detail": f"{100 * now_share:.1f}% of all activity, up {100 * gains[best]:.1f} points in two minutes.",
                            "action": "Check its stock and show it on the runway."})
        if trend["colors"] and trend["styles"]:
            busiest = max(trend["zones"], key=lambda z: z["fitting_room"])
            out.append({"title": f"{trend['colors'][0]['name'].capitalize()} and {trend['styles'][0]['name']} lead now",
                        "detail": f"Most fitting-room activity is in the {name(busiest['zone_id'])}, with {busiest['fitting_room']:,} events a minute.",
                        "action": f"Place {trend['colors'][0]['name']} pieces there."})
    tried = batch.get("tried_not_bought", [])
    if tried and tried[0]["purchase_per_100_fittings"] < 0.6 * tried[0]["store_average"]:
        t = tried[0]
        out.append({"title": f"{t['garment_id']} is tried on but not bought",
                    "detail": f"{t['purchase_per_100_fittings']:.0f} purchases per 100 fittings. The store average is {t['store_average']:.0f}.",
                    "action": "Check its fit, sizes and price."})
    styles = [s for s in batch.get("style_funnel", []) if s["return_per_100_purchases"]]
    if len(styles) > 1:
        styles.sort(key=lambda s: s["return_per_100_purchases"])
        worst, middle = styles[-1], styles[len(styles) // 2]
        if worst["return_per_100_purchases"] > 1.4 * middle["return_per_100_purchases"]:
            out.append({"title": f"{worst['style'].capitalize()} garments come back often",
                        "detail": f"{worst['return_per_100_purchases']:.0f} returns per 100 purchases. A typical style has {middle['return_per_100_purchases']:.0f}.",
                        "action": "Review sizing advice for this style."})
    return out[:6]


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
    settings_now = db.control.find_one({"_id": "settings"})
    zones = {z: rows[0] for z, rows in spaces.items() if rows}
    capacity = {z["_id"]: z["capacity"] for z in db.zones.find()}
    return jsonify(
        now=t,
        settings=settings_now,
        advice=advice(zones, capacity, trend[0] if trend else None, settings_now),
        scenarios=db.control.find_one({"_id": "scenarios"}),
        batch=db.control.find_one({"_id": "batch_status"}),
        trend=trend[0] if trend else None,
        zones=zones, capacity=capacity,
        zone_history=newest("space_conditions", {"zone_id": zone, "readings": {"$gte": 5}}, "window_start", 60)[::-1],
        devices=list(db.devices.find().sort("_id")),
        device_history=newest("activation_states", {"device_id": device, "readings": {"$gte": 5}}, "window_start", 60)[::-1],
        commands={c["_id"]: c for c in db.design_commands.find()},
        history=newest("command_history", {}, "issued_at", 12, {"_id": 0}),
        accuracy=newest("sketch_audits", {}, "window_start", 45)[::-1],
        metrics=metrics, dropped_late=dropped[0]["n"] if dropped else 0)


@app.get("/api/output/<kind>/<target>")
def output(kind: str, target: str):
    """For the hardware: a light controller asks here for its current command,
    for example /api/output/garment/dev_01 or /api/output/interior/atrium."""
    c = db.design_commands.find_one({"_id": f"{kind}:{target}"}, {"_id": 0, "output": 1, "issued_at": 1})
    return jsonify(c) if c else (jsonify(error="No command for this target."), 404)


@app.get("/api/insights")
def insights():
    """The latest results of the Spark SQL analyses."""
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
    """Stores a slider value. The producer and Spark read the settings every second or batch."""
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
    """Starts a scenario that the simulator plays for one minute."""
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
    """Runs in the background and checks every window once, after it has closed."""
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
    print("THE DASHBOARD IS READY. Open http://localhost:" + os.getenv("WEB_PORT", "8090"))
    serve(app, host="0.0.0.0", port=8080, threads=8)
