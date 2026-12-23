"""A small Kafka consumer that prints what is inside a topic.

    python consumer.py                              follow all three topics, one line per second
    python consumer.py --topic fashion_events --show 5     print five messages and stop

Spark is the real consumer of this project (see StreamingApp.scala). This script is for looking
inside Kafka, for example in the demo video: it shows the messages, their key and their partition.
"""
import argparse
import os
import time
from collections import Counter

from confluent_kafka import Consumer

TOPICS = ["fashion_events", "environment_events", "wearable_events"]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--topic", choices=TOPICS, help="read only this topic")
    p.add_argument("--show", type=int, default=0, help="print this many full messages, then stop")
    p.add_argument("--seconds", type=int, default=0, help="stop after this many seconds, 0 = until Ctrl+C")
    a = p.parse_args()

    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_SERVERS", "localhost:29092"),
        # Consumers with the same group.id share the partitions of a topic between them.
        # This group is our own, so reading here takes nothing away from Spark.
        "group.id": "sea-within-viewer",
        "auto.offset.reset": "latest",   # start with new messages, not with old ones
        "enable.auto.commit": False,     # do not remember the position, always start with new messages
    })
    consumer.subscribe([a.topic] if a.topic else TOPICS)

    shown, counts, began, last_print = 0, Counter(), time.time(), time.time()
    try:
        while not (a.seconds and time.time() - began > a.seconds):
            message = consumer.poll(0.5)   # wait up to half a second for the next message
            if message is not None and message.error() is None:
                counts[(message.topic(), message.partition())] += 1
                if a.show:
                    print(f"{message.topic()}  partition {message.partition()}  offset {message.offset()}  key {message.key().decode()}")
                    print("   ", message.value().decode())
                    shown += 1
                    if shown == a.show:
                        break
            # Once a second: how many messages came from each partition?
            if not a.show and time.time() - last_print >= 1:
                print("  ".join(f"{topic}[{partition}]={n}" for (topic, partition), n in sorted(counts.items())) or "waiting")
                counts.clear()
                last_print = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
