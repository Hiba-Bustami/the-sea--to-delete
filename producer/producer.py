"""Sends events to Kafka, live or from the files made by generate_data.py.

STEP 1b of the pipeline: send events.
    in:    events from simulator.py, or files
    out:   JSON messages in the Kafka topics fashion_events, environment_events, wearable_events
    next:  Spark reads them, see spark/src/main/scala/seawithin/StreamingApp.scala

    python producer.py                      live simulation at the rate chosen in the interface
    python producer.py --replay ../data     replays the files with their timestamps moved to now
"""
import argparse
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import orjson
from confluent_kafka import Producer
from pymongo import MongoClient

from simulator import Store, iso

TICK = 0.05  # seconds between two groups of fashion events

# The partition key decides which events stay in order and on the same partition.
KEYS = {"fashion_events": "garment_id", "environment_events": "zone_id", "wearable_events": "device_id"}


class Sender:
    """The Kafka producer. Turns events into JSON and sends them to their topic."""

    def __init__(self):
        self.kafka = Producer({
            "bootstrap.servers": os.getenv("KAFKA_SERVERS", "localhost:29092"),
            "enable.idempotence": True,   # a retry never stores the same message twice
            # Same hash as Kafka's Java clients. The library's default left one of the three
            # wearable partitions empty.
            "partitioner": "murmur2_random",
            "linger.ms": 20,              # wait 20 ms to send many messages in one request
            "compression.type": "lz4",    # JSON shrinks well, which saves network and disk
            "queue.buffering.max.messages": 500_000,
        })
        self.sent = 0

    def send(self, topic: str, events: list[dict]) -> None:
        key = KEYS[topic]
        for e in events:
            while True:
                try:
                    self.kafka.produce(topic, orjson.dumps(e), key=e[key])
                    break
                except BufferError:       # the local queue is full: wait until Kafka has taken some
                    self.kafka.poll(0.1)
        self.sent += len(events)
        self.kafka.poll(0)


def live(sender: Sender) -> None:
    """Simulates the store without end. Settings and scenarios from the interface are read once a second."""
    db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"))[os.getenv("MONGO_DB", "sea_within")]
    store = Store(seed=int(time.time()))
    rate, scenarios, owed = 0, {}, 0.0
    last = time.time()
    second = half = 0
    reported, sent_before = last, 0
    while True:
        now = time.time()
        # Once a second: read the settings, move the store on, send one reading per room sensor.
        if int(now) != second:
            second = int(now)
            rate = max(0, min(20_000, int((db.control.find_one({"_id": "settings"}) or {}).get("event_rate", 0))))
            scenarios = db.control.find_one({"_id": "scenarios"}) or {}
            store.step(now, scenarios)
            sender.send("environment_events", store.environment(now))
        # Twice a second: one reading per wearable.
        if int(now * 2) != half:
            half = int(now * 2)
            sender.send("wearable_events", store.wearable(now))
        # After a pause, at most one second of events is made up for.
        elapsed = min(1.0, now - last)
        owed += rate * elapsed  # events due since the last round, fractions are kept for the next one
        n, last = int(owed), now
        owed -= n
        sender.send("fashion_events", store.fashion(n, now, scenarios, spread=max(elapsed, TICK)))
        # Every five seconds: tell the interface how much was really sent.
        if now - reported >= 5:
            db.pipeline_metrics.insert_one({"query": "producer", "ts": datetime.fromtimestamp(now, timezone.utc),
                                            "sent_per_s": (sender.sent - sent_before) / (now - reported)})
            reported, sent_before = now, sender.sent
        time.sleep(max(0.0, TICK - (time.time() - now)))


def replay(sender: Sender, folder: Path, speed: float) -> None:
    """Sends the records of the files in time order, with the same pauses between them."""
    def read(topic: str):
        with open(folder / f"{topic}.jsonl", "rb") as f:
            for line in f:
                e = orjson.loads(line)
                yield datetime.fromisoformat(e["timestamp"]).timestamp(), topic, e

    events = sorted((x for t in KEYS for x in read(t)), key=lambda x: x[0])
    # The first event is sent now. Every other event keeps its distance to the first one.
    first, begin = events[0][0], time.time()
    for ts, topic, e in events:
        due = begin + (ts - first) / speed
        if due - time.time() > 0.01:
            time.sleep(due - time.time())
        e["timestamp"] = iso(due)
        sender.send(topic, [e])
    sender.kafka.flush()
    print(f"replayed {sender.sent:,} records in {time.time() - begin:.0f} s")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--replay", type=Path, help="folder with the .jsonl files")
    p.add_argument("--speed", type=float, default=1.0, help="replay speed, 2 is twice as fast")
    args = p.parse_args()
    if args.replay:
        replay(Sender(), args.replay, args.speed)
    else:
        live(Sender())
