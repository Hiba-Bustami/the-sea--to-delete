"""Kills Spark in the middle of its work and checks that no event is lost or stored twice.

    python benchmarks/crash_test.py [compose project name]

Start the system first and let it run for at least a minute. Each fashion event ID ends in a
running number, so a lost event would leave a gap between the first and the last stored number.
"""
import os
import subprocess
import sys
import time

from pymongo import MongoClient

compose = ["docker", "compose"] + (["-p", sys.argv[1]] if len(sys.argv) > 1 else [])
db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"))["sea_within"]


def run(*args: str) -> None:
    subprocess.run([*compose, *args], check=True, capture_output=True)


print("killing Spark without warning")
run("kill", "-s", "SIGKILL", "spark")
at_kill = db.fashion_events.estimated_document_count()
time.sleep(20)
print("starting Spark again")
run("start", "spark")
time.sleep(40)
run("stop", "producer")
time.sleep(15)

r = next(db.fashion_events.aggregate([
    {"$project": {"n": {"$toLong": {"$last": {"$split": ["$_id", "_"]}}}}},
    {"$group": {"_id": None, "stored": {"$sum": 1}, "first": {"$min": "$n"}, "last": {"$max": "$n"}}}]))
expected = r["last"] - r["first"] + 1
run("start", "producer")
print(f"stored when killed {at_kill:,}, stored now {r['stored']:,}, sent in that range {expected:,}")
print("missing:", expected - r["stored"])
