# Demo video and live session

## Before you start

1. `docker compose up --build` at least ten minutes early, so that the charts have history.
2. Open <http://localhost:8090>. Check that "Events sent" shows about 1,000 per second.
3. Press **Run on the last hour** once, so that the Spark SQL tables are filled.
4. Laptop on mains power. Close other heavy programs.

## Video script (at most 5 minutes, your own voice)

| Time | On screen | Say, in your own words |
|---|---|---|
| 0:00 | Top of the interface | The problem: a store collects events but reacts days later. This system reacts within seconds. |
| 0:25 | Architecture figure in the paper | Three streams, Kafka, Spark in Scala, MongoDB, interface. One sentence for each. |
| 1:00 | Terminal: `docker compose exec producer python consumer.py --topic fashion_events --show 5` | These are the raw JSON events. |
| 1:20 | **Scenario 1.** Choose a wearer, press **Raise this wearer's activation** | The 30-second average rises, crosses both thresholds, and the garment goes from blue to purple. Lower a threshold: the same signal now gives another colour. |
| 2:20 | **Scenario 2.** Choose a zone, press **Fill this zone with people** | Occupancy and CO₂ rise, the room changes its mood and ventilation goes to boost. |
| 3:10 | **Scenario 3.** Move the ε slider to 0.05, wait for two new windows, then back to 0.001 | A smaller table saves memory but lets wrong garments into the top ten. Show the error chart and the comparison table. |
| 4:20 | Press **Run on the last hour** | Spark SQL over the history. Read one result aloud: purchases per 100 fittings by CO₂ level. Mention that this pattern was put into the synthetic data. |
| 4:50 | Top of the interface | One closing sentence. |

After the ε slider moves, Spark restarts one query. The first result with the new size appears in
the accuracy panel after about 25 to 100 seconds. Talk about the sizing formula while you wait, or cut the video.

## Live session (25 minutes)

1. **Pitch, 5 minutes.** The floor manager's question, the architecture figure, the three
   contributions from the introduction of the paper.
2. **Demonstration, 10 minutes.** The three scenarios of the video, slower. Be ready to change a value
   on request: every slider works while the system runs.
3. **Questions, 10 minutes.** See below.

## Questions you should be able to answer

**Why Kafka and not directly into Spark?** Kafka keeps events when Spark is stopped. Two separate
queries (the raw archive and the trends) read the same fashion topic at their own pace. Try it: `docker compose stop spark`, wait,
`docker compose start spark`. No event is lost.

**Why three topics and not one?** The streams have different fields, rates, keys and numbers of
partitions. With one topic every query would read and throw away most messages.

**What is the watermark?** Spark waits 20 seconds of event time for late events, then closes the
window and frees its memory. Our data is up to 10 seconds late, plus 0.2 % that is one to two
minutes late. Those very late events miss some or all of their three
windows: one that is about 60 to 85 seconds late can still reach the newest of them. All of them are in
the raw history. The number "Dropped as too late" on the dashboard is Spark's own counter. It counts
pre-aggregated rows, not single events, so do not read it as a number of events.

**Why output mode `update`?** The interface shows windows while they fill. `append` would show a
window only after the watermark has passed. `complete` would keep all windows forever.

**Why a 60-second window with a 20-second slide for trends, but 30 and 10 for signals?** Rankings
need enough events to be stable. A garment has to react quickly, but not to a single reading.

**How did you choose the sketch size?** Accepted error ε = 0.001 of all events in the window, and
failure probability δ = 0.01. Width = ⌈e/ε⌉ = 2719, depth = ⌈ln(1/δ)⌉ = 5. At 8 bytes per counter
that is 106 KB. See `SketchParams.scala`. Spark's own method with ε and confidence uses slightly
different formulas (2/ε and log₂), so the code passes width and depth itself.

**A sketch cannot list its keys. Where does the top ten come from?** Next to the sketch, the
aggregator keeps 100 to 200 garments with the highest estimates. See `reduce` and `merge` in
`TrendAggregator.scala`.

**Why does the sketch only overcount?** Different garments can share a counter, which only adds.
The smallest of the five counters is the best estimate.

**Why is the error below zero right after a start?** The first windows also contain simulated events
that arrive one to two minutes late. The watermark drops most of them from the live windows, but the exact
count over the history includes them. With so few events in the window this is visible. The sketch
itself never undercounts the events it has seen.

**Is the exact method not good enough here?** At this size, yes, it would fit in memory. The
sketch pays off because its size stays the same with more garments, more partitions and longer
periods, and because sketches can be added. Compare the numbers in the paper.

**Built-in `count_min_sketch` or your own aggregator?** The counters are Spark's `CountMinSketch`
class. The aggregator around it adds the candidate list and keeps the state in Spark's
checkpointed state store, so it survives a restart.

**What happens if Spark crashes in the middle of a batch?** It repeats the batch. Documents have
fixed `_id` values and are replaced, so nothing is counted twice. See `STORAGE.md`, section 4.

**Does it detect emotions?** No. It measures a physical change against the wearer's resting values.
The weights in `DesignRules.scala` are design choices, not medical ones.

**Is the data real?** No. It is simulated, and `simulator.py` lists the patterns that were put in.
Kafka, Spark, MongoDB and the measurements are real.
