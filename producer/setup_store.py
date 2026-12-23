"""Runs once before everything else: Kafka topics, MongoDB indexes, reference data, settings.

STEP 0 of the pipeline. Run by the container "setup", which stops when it is finished.
"""
import os

from confluent_kafka.admin import AdminClient, NewTopic
from pymongo import ASCENDING, DESCENDING, MongoClient

import catalog as c

RAW_HOURS = float(os.getenv("RAW_RETENTION_HOURS", "6"))
DAY = 86_400

# topic -> partitions. Fashion has by far the most traffic, so it gets the most partitions.
TOPICS = {"fashion_events": 6, "environment_events": 3, "wearable_events": 3}

SETTINGS = {
    "_id": "settings", "event_rate": int(os.getenv("EVENT_RATE", "1000")), "epsilon": 0.001,
    "threshold_low": 0.35, "threshold_high": 0.65, "co2_limit": 1000,
    "garment_overrides": {}, "batch_requested_at": 0,
}


def create_topics() -> None:
    """Creates the topics that do not exist yet. Old messages are deleted after six hours."""
    admin = AdminClient({"bootstrap.servers": os.getenv("KAFKA_SERVERS", "localhost:29092")})
    existing = admin.list_topics(timeout=30).topics
    new = [NewTopic(t, n, 1, config={"retention.ms": str(6 * 3_600_000), "retention.bytes": str(512 * 1024**2)})
           for t, n in TOPICS.items() if t not in existing]
    for topic, future in (admin.create_topics(new) if new else {}).items():
        future.result()
        print("created topic", topic)


def create_indexes(db) -> None:
    """Without an index MongoDB reads a whole collection to answer a question."""
    # TTL means time to live: MongoDB deletes a document when this field is older than `seconds`.
    def ttl(name: str, field: str, seconds: float) -> None:
        db[name].create_index([(field, ASCENDING)], expireAfterSeconds=int(seconds))

    # Raw history: a time index for batch jobs, which also deletes old events.
    for name in TOPICS:
        ttl(name, "ts", RAW_HOURS * 3600)
    # Exact counts and history of one garment.
    db.fashion_events.create_index([("garment_id", ASCENDING), ("ts", DESCENDING)])

    # Live results: the interface asks for the newest windows of one zone or one device.
    db.space_conditions.create_index([("zone_id", ASCENDING), ("window_start", DESCENDING)])
    db.activation_states.create_index([("device_id", ASCENDING), ("window_start", DESCENDING)])
    for name in ("space_conditions", "activation_states", "fashion_trends", "window_sketches"):
        ttl(name, "window_start", 7 * DAY)

    db.command_history.create_index([("issued_at", DESCENDING)])
    db.pipeline_metrics.create_index([("query", ASCENDING), ("ts", DESCENDING)])
    ttl("pipeline_metrics", "ts", DAY)


def seed(db) -> None:
    """Reference data (garments, devices, zones) and the first settings."""
    if db.garments.estimated_document_count() != c.GARMENTS:
        db.garments.drop()
        db.garments.insert_many(c.garment_documents(), ordered=False)
    for name, docs in (("devices", c.device_documents()), ("zones", c.zone_documents())):
        for d in docs:
            db[name].replace_one({"_id": d["_id"]}, d, upsert=True)
    # Settings chosen by a visitor survive a restart.
    db.control.update_one({"_id": "settings"}, {"$setOnInsert": SETTINGS}, upsert=True)
    db.control.update_one({"_id": "scenarios"}, {"$setOnInsert": {"surge": None}}, upsert=True)


if __name__ == "__main__":
    create_topics()
    database = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27018"))[os.getenv("MONGO_DB", "sea_within")]
    create_indexes(database)
    seed(database)
    print("setup finished")
