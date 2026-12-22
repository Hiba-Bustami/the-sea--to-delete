# The Sea Within

A real-time big data system for a fashion store. It reads three streams of events (shoppers and
garments, room sensors, wearables), analyses them while they arrive, and turns the results into
commands for a light-emitting garment and a responsive interior.

Course project for Big Data Analytics (489124), An-Najah National University, Winter 2026/2027.

```
producer (Python) -> Kafka, 3 topics -> Spark Structured Streaming (Scala) -> MongoDB <-> Spark SQL (Scala)
                                                                                |
                                                                 interface (Flask), port 8080
```

## Run it

You need Docker with at least 6 GB of memory. The first build takes several minutes.

```bash
docker compose up --build
```

Open <http://localhost:8080>. The first results appear about a minute after Spark starts.
The Spark UI is at <http://localhost:4040>.

| Task | Command |
|---|---|
| Stop, keep the data | `docker compose down` |
| Stop and delete the data and checkpoints | `docker compose down -v` |
| Run the Spark SQL analytics | the button in the interface |
| Start with another event rate | `EVENT_RATE=500 docker compose up --build` (first start only, later use the slider) |

Delete data and checkpoints only together (`down -v`). A checkpoint without its data, or the
reverse, leaves a gap in the history.

## Create fake data

```bash
pip install -r producer/requirements.txt
python producer/generate_data.py                       # 60,000 records into data/
python producer/generate_data.py --records 1000000     # any number from 50,000
```

The three files contain exactly the messages that Kafka receives. To send files instead of the
live simulation:

```bash
docker compose stop producer
python producer/producer.py --replay data              # original speed, timestamps moved to now
docker compose start producer
```

All data is synthetic. `producer/simulator.py` lists the patterns that were put in on purpose.

## Where things are

| Path | Content |
|---|---|
| `producer/generate_data.py` | writes fake data files, at least 50,000 records |
| `producer/simulator.py`, `producer.py` | the simulated store, and the Kafka producer |
| `producer/setup_store.py` | Kafka topics, MongoDB indexes, reference data |
| `spark/.../StreamingApp.scala` | the streaming queries and the design commands |
| `spark/.../TrendAggregator.scala` | Count-Min Sketch with a top-garment list, as a Spark aggregator |
| `spark/.../SketchParams.scala` | sketch size derived from the accepted error |
| `spark/.../DesignRules.scala` | activation score, garment levels, interior moods |
| `spark/.../BatchAnalytics.scala` | the Spark SQL queries |
| `web/` | the interface |
| `benchmarks/` | scripts behind the numbers and figures in the paper |
| `docs/STORAGE.md` | event shapes and the MongoDB design |
| `docs/DEMO.md` | video script, demo plan and likely questions |
| `paper/` | the demo paper (LaTeX) |

## Tests

```bash
docker run --rm -v "$PWD/spark:/w" -w /w sbtscala/scala-sbt:eclipse-temurin-17.0.15_6_1.11.3_2.13.16 sbt test
```

## AI assistance

Code, documentation and the paper draft were written with the help of Claude (Anthropic).
