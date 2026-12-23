"""Creates fake data files with at least 50,000 records.

    python generate_data.py                          60,000 records in ../data
    python generate_data.py --records 1000000 --seed 7

Writes one JSON object per line, exactly the messages that Kafka receives:
    fashion_events.jsonl, environment_events.jsonl, wearable_events.jsonl
The same seed always gives the same files.
"""
import argparse
from datetime import datetime, timezone
from pathlib import Path

import orjson

import catalog as c
from simulator import Store

MINIMUM = 50_000


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--records", type=int, default=60_000, help=f"total over the three streams, at least {MINIMUM}")
    p.add_argument("--minutes", type=float, default=10, help="period of simulated time that the data covers")
    p.add_argument("--start", default="2026-12-19T09:00:00+00:00", help="time of the first event")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", type=Path, default=Path(__file__).resolve().parent.parent / "data")
    a = p.parse_args()

    seconds = int(a.minutes * 60)
    per_second = len(c.ZONES) * c.SENSORS_PER_ZONE + c.DEVICES * 2  # sensors at 1 Hz, wearables at 2 Hz
    fashion_total = a.records - seconds * per_second
    if a.records < MINIMUM:
        p.error(f"--records must be at least {MINIMUM}")
    if fashion_total <= 0:
        p.error("the period is too long for this number of records: lower --minutes or raise --records")

    a.out.mkdir(parents=True, exist_ok=True)
    start = datetime.fromisoformat(a.start).astimezone(timezone.utc).timestamp()
    store = Store(a.seed)
    counts = dict.fromkeys(["fashion_events", "environment_events", "wearable_events"], 0)
    files = {name: open(a.out / f"{name}.jsonl", "wb") for name in counts}

    def write(name: str, events: list[dict]) -> None:
        counts[name] += len(events)
        files[name].writelines(orjson.dumps(e) + b"\n" for e in events)

    # Walk through the simulated time second by second and write what happens in each second.
    for s in range(seconds):
        now = start + s + 1
        store.step(now, {})
        # Spread the fashion events evenly, so that the total is exactly the requested number.
        n = fashion_total * (s + 1) // seconds - fashion_total * s // seconds
        write("fashion_events", store.fashion(n, now, {}, spread=1.0))
        write("environment_events", store.environment(now))
        write("wearable_events", store.wearable(now - 0.5))
        write("wearable_events", store.wearable(now))
    for f in files.values():
        f.close()

    for name, n in counts.items():
        print(f"{name:20} {n:>10,} records  {a.out / (name + '.jsonl')}")
    print(f"{'total':20} {sum(counts.values()):>10,} records")


if __name__ == "__main__":
    main()
