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

## Look inside Kafka

Spark is the consumer that does the work. `consumer.py` is a small extra one that shows the messages:

```bash
docker compose exec producer python consumer.py --topic fashion_events --show 5   # five full messages
docker compose exec producer python consumer.py                                   # messages per partition, every second
```

All data is synthetic. `producer/simulator.py` lists the patterns that were put in on purpose.

## Where things are

To understand the code, read it in the order of the data: `simulator.py`, `producer.py`,
`StreamingApp.scala`, `TrendAggregator.scala`, `DesignRules.scala`, `BatchAnalytics.scala`, `app.py`.

| Path | Content |
|---|---|
| `producer/generate_data.py` | writes fake data files, at least 50,000 records |
| `producer/simulator.py`, `producer.py` | the simulated store, and the Kafka producer |
| `producer/consumer.py` | prints what is inside a Kafka topic |
| `producer/setup_store.py` | Kafka topics, MongoDB indexes, reference data |
| `spark/.../StreamingApp.scala` | the streaming queries and the design commands |
| `spark/.../TrendAggregator.scala` | Count-Min Sketch with a top-garment list, as a Spark aggregator |
| `spark/.../SketchParams.scala` | sketch size derived from the accepted error |
| `spark/.../DesignRules.scala` | activation score, garment levels, interior moods |
| `spark/.../BatchAnalytics.scala` | the Spark SQL queries |
| `web/` | the interface |
| `benchmarks/` | scripts behind the numbers and figures in the paper |
| `docs/STORAGE.md` | event shapes and the MongoDB design |
| `docs/CHECKLIST.md` | every requirement, where it is, how it was checked, future work |
| `docs/DEMO.md` | video script, demo plan and likely questions |
| `paper/` | the demo paper (LaTeX) |
| `proposal/` | the one-page proposal (LaTeX) |

![Architecture](docs/architecture.png)

## Measurements

| Script | What it shows |
|---|---|
| `benchmarks/run_sketch.sh` | Count-Min Sketch against exact counting: error, memory, time |
| `benchmarks/load_test.py` | latency at 1,000, 4,000 and 8,000 events per second (6 minutes) |
| `benchmarks/crash_test.py` | kills Spark and checks that no event is missing |
| `benchmarks/make_figures.py` | figure and tables of the paper from `benchmarks/results/` |

Results on 4 virtual cores: 106 KB instead of 8.5 MB for the sketch with 0.68 % error on the top ten
garments, and a median of 2.9 s from event to database at 8,000 events per second.

## Tests

```bash
docker run --rm -v "$PWD/spark:/w" -w /w sbtscala/scala-sbt:eclipse-temurin-17.0.15_6_1.11.3_2.13.16 sbt test
```

## AI assistance

Code, documentation and the paper draft were written with the help of Claude (Anthropic).
