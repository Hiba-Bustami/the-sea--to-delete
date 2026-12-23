"""Measures latency and throughput of the running system at several event rates.

    python benchmarks/load_test.py                 1,000, 4,000 and 8,000 events per second

Start the system first (docker compose up) and do not use the interface meanwhile.
Writes benchmarks/results/load.csv. All values come from `pipeline_metrics`, which Spark and the
producer fill while they work. Latency runs from the event's own timestamp until the event is
stored in MongoDB, so it includes the waiting time for the next micro-batch.
"""
import csv
import os
import statistics as st
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pymongo import MongoClient

SETTLE, MEASURE = 45, 75  # seconds
rates = [int(x) for x in sys.argv[1:]] or [1000, 4000, 8000]
db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"))["sea_within"]
before = db.control.find_one({"_id": "settings"})["event_rate"]
rows = []
try:
    for rate in rates:
        db.control.update_one({"_id": "settings"}, {"$set": {"event_rate": rate}})
        time.sleep(SETTLE + MEASURE)
        since = datetime.now(timezone.utc) - timedelta(seconds=MEASURE)

        def values(query: str, field: str) -> list[float]:
            return [d[field] for d in db.pipeline_metrics.find({"query": query, "ts": {"$gte": since}})]

        archived = values("archive-fashion_events", "input_rows")
        commands = [c["reaction_ms"] for c in db.design_commands.find({"kind": "garment"})]
        rows.append({
            "target_rate": rate,
            "sent_per_s": round(st.mean(values("producer", "sent_per_s"))),
            "stored_per_s": round(sum(archived) / MEASURE),
            "latency_p50_s": round(st.median(values("latency-fashion_events", "p50_ms")) / 1000, 2),
            "latency_p95_s": round(st.median(values("latency-fashion_events", "p95_ms")) / 1000, 2),
            "archive_batch_s": round(st.median(values("archive-fashion_events", "batch_ms")) / 1000, 2),
            "trend_batch_s": round(st.median(values("trends", "batch_ms")) / 1000, 2),
            "trend_state_kb": round(st.median(values("trends", "state_bytes")) / 1024),
            "garment_reaction_s": round(st.median(commands) / 1000, 2),
        })
        print(rows[-1], flush=True)
finally:
    db.control.update_one({"_id": "settings"}, {"$set": {"event_rate": before}})
out = Path(__file__).parent / "results" / "load.csv"
out.parent.mkdir(exist_ok=True)
with open(out, "w", newline="") as f:
    w = csv.DictWriter(f, rows[0])
    w.writeheader()
    w.writerows(rows)
