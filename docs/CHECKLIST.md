# What was asked for, and where it is

Checked three times against the running system, on 22 and 23 December 2026. The second and third
checks used a fresh copy of this repository.

## Events

| Asked for | Where | Checked |
|---|---|---|
| `fashion_events`, `environment_events`, `wearable_events` with the agreed fields | `producer/simulator.py`, `Model.scala` | Messages read back from Kafka have every field, with the same names. `zone_id` was added to `fashion_events`. |
| Script that creates at least 50,000 records | `producer/generate_data.py` | Makes 60,000 by default and refuses less than 50,000. Replayed through Kafka: 31,200 + 14,400 + 14,400 = 60,000 stored. |

## Pipeline

| Asked for | Where | Checked |
|---|---|---|
| Kafka, more than one partition, reasoned key | `setup_store.py`, `STORAGE.md` | 6 + 3 + 3 partitions, all receive data |
| Spark in Scala | `spark/` | Spark 4.0.5, 7 unit tests |
| Windowed, stateful query with watermark | `StreamingApp.scala` | 60 s / 20 s and 30 s / 10 s windows, 20 s watermark, output mode `update`, MongoDB sink |
| Probabilistic data structure, derived parameters | `SketchParams.scala`, `TrendAggregator.scala` | Count-Min Sketch, 2719 x 5. HyperLogLog++ for unique customers |
| Approximate against exact: error, memory, time | `benchmarks/run_sketch.sh`, live in the interface | `benchmarks/results/sketch.csv`, and `hyperloglog.csv` for unique customers |
| Kafka producer | `producer/producer.py` | Live rate from 0 to 10,000 events per second, or replay of files |
| Kafka consumers | Six Spark queries (`readTopic` in `StreamingApp.scala`), and `producer/consumer.py` to look at messages | Every partition delivers messages |
| Fault tolerance | checkpoints, fixed `_id` values | `benchmarks/crash_test.py`: Spark killed and started again, 0 of 332,902 fashion events missing |
| MongoDB through the Spark connector, schema, index | `Mongo.scala`, `STORAGE.md` | The interface's zone, device, trend and garment queries use an index |
| Spark SQL for long-term trends and tuning | `BatchAnalytics.scala` | Seven analyses, one of them suggests thresholds that can be applied with a click |
| Design commands for hardware | `DesignRules.scala` | `GET /api/output/garment/dev_01` gives a light controller its current command |

## Dashboard and outputs

| Asked for | Where on the page |
|---|---|
| Top garments, fitting-room activity, colours, styles | Four charts in the middle |
| Light, temperature, humidity, noise, CO₂, occupancy | "Space conditions" table, six gauges, time chart |
| Physiological activation and responsiveness | "Interactive results" |
| Business insight | "What the store should know now" and the Spark SQL section |
| Garment: colour, LED brightness, soft blue glow, blue-purple flow, brighter purple patterns | Top left |
| Interior: light, atmosphere, digital art | Top right, driven by occupancy and fashion activity of the zone |
| Controls that change the system | Three scenario buttons, five sliders, light pattern by hand |

## How the work is distributed

* Kafka splits each topic into partitions, and Spark reads the partitions in parallel.
* Each task builds its own partial sketch from the events of its partitions. Spark then adds the
  partial sketches. Only about 106 KB per task and window is moved, not the events themselves.
* Averages work the same way: each task sends a sum and a count, and Spark adds them.
* Here all tasks run on one computer (`local[12]`). On a cluster only the `--master` option changes,
  together with a shared checkpoint folder and more than one Kafka broker.

## Deliverables of the course document

| Section | Deliverable | State |
|---|---|---|
| 7 | One-page proposal | `proposal/proposal.pdf` |
| 8 | Demo paper, ACM sigconf, at most 4 pages plus references | `paper/main.pdf`, LaTeX source beside it. The video link is still missing |
| 9.1 | Public repository, README, data sample, benchmark scripts | this repository, samples in `docs/`. The history starts on 22 December 2026 |
| 9.2 | Demo video with narration, at most 5 minutes | to be recorded, script in `DEMO.md` |
| 9.3 | Live session: pitch, demonstration, questions | plan and likely questions in `DEMO.md` |

## Still open

* The demo video must be recorded with your own voice.
* Garment and room are drawn on the screen. No physical LEDs were connected.

## Future work

1. **Real sources.** Connect RFID readers, sensors and a wearable through their own producers. The
   message format can stay as it is.
2. **Real lights.** A microcontroller such as an ESP32 reads `/api/output/...` and drives an LED strip.
3. **Three Kafka brokers with replication 3 and a Spark cluster**, to survive the loss of a machine.
4. **Learned responses.** Replace the fixed thresholds by a model per wearer, trained on the history.
5. **Bloom filter** for repeated RFID reads of the same tag, which real readers produce often.
6. **Privacy.** Wearable signals of real people need consent, pseudonyms and a shorter storage time.
7. **Skewed keys.** Split the most popular garments over several partitions when rates grow.
