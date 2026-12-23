package seawithin

import scala.collection.mutable

import org.apache.spark.sql.{Encoder, Encoders}
import org.apache.spark.sql.expressions.Aggregator
import org.apache.spark.util.sketch.CountMinSketch

/** What Spark keeps in its state store for one open window.
  *
  * The size does not grow with the number of garments: a fixed table of counters,
  * a bounded candidate list, and a few small exact maps.
  */
class TrendBuffer(val sketch: CountMinSketch) extends Serializable {
  /** Likely top garments. A sketch can answer "how many times did X appear?" but cannot
    * list its keys, so the heaviest keys seen so far are remembered here. */
  val candidates = mutable.HashMap.empty[String, Long]
  /** Garments at or below this estimate do not enter the candidate list. */
  var floor = 0L
  val eventTypes = mutable.HashMap.empty[String, Long]
  val colors = mutable.HashMap.empty[String, Long]
  val styles = mutable.HashMap.empty[String, Long]
  val zoneEvents = mutable.HashMap.empty[String, Long]
  val zoneFitting = mutable.HashMap.empty[String, Long]
}

/** STEP 3, the probabilistic part. Used by the query `trends` in StreamingApp.scala.
  *
  * Windowed heavy hitters: Count-Min Sketch plus a candidate list.
  *
  * A Count-Min Sketch is a table of counters with 5 rows. Every garment ID is hashed to one
  * counter per row. An event adds 1 to these five counters. To ask how often a garment occurred,
  * take the smallest of its five counters: the others may also contain counts of other garments.
  *
  * Kafka partitions are sketched independently (`reduce`) and then added together
  * (`merge`). Adding two sketches of equal size and seed gives exactly the sketch of the
  * combined data, which is why this scales out without shuffling individual events.
  */
class TrendAggregator(params: SketchParams, topK: Int = 10)
    extends Aggregator[FashionEvent, TrendBuffer, TrendResult] {

  private val maxCandidates = topK * 20
  private val keepCandidates = topK * 10

  /** An empty buffer, for a new window. */
  override def zero: TrendBuffer =
    new TrendBuffer(CountMinSketch.create(params.depth, params.width, TrendAggregator.Seed))

  /** Adds one event to the buffer. Runs once per event and window, so it must be fast. */
  override def reduce(b: TrendBuffer, e: FashionEvent): TrendBuffer = {
    if (e.garment_id != null) {
      b.sketch.addString(e.garment_id)
      val estimate = b.sketch.estimateCount(e.garment_id)
      if (estimate > b.floor || b.candidates.contains(e.garment_id)) {
        b.candidates(e.garment_id) = estimate
        if (b.candidates.size > maxCandidates) prune(b)
      }
    }
    add(b.eventTypes, e.event_type, 1)
    add(b.colors, e.color_pref, 1)
    add(b.styles, e.style_pref, 1)
    add(b.zoneEvents, e.zone_id, 1)
    if (e.event_type == "fitting_room_activity") add(b.zoneFitting, e.zone_id, 1)
    b
  }

  /** Adds buffer b to buffer a. Runs when partial results of several tasks come together. */
  override def merge(a: TrendBuffer, b: TrendBuffer): TrendBuffer = {
    a.sketch.mergeInPlace(b.sketch)
    // The merged table gives new, larger estimates, so every candidate is asked again.
    val keys = a.candidates.keySet.toSet ++ b.candidates.keySet
    a.candidates.clear()
    a.floor = 0L
    keys.foreach(k => a.candidates(k) = a.sketch.estimateCount(k))
    if (a.candidates.size > maxCandidates) prune(a)
    b.eventTypes.foreach { case (k, n) => add(a.eventTypes, k, n) }
    b.colors.foreach { case (k, n) => add(a.colors, k, n) }
    b.styles.foreach { case (k, n) => add(a.styles, k, n) }
    b.zoneEvents.foreach { case (k, n) => add(a.zoneEvents, k, n) }
    b.zoneFitting.foreach { case (k, n) => add(a.zoneFitting, k, n) }
    a
  }

  /** Turns the buffer into the result that is stored in MongoDB. */
  override def finish(b: TrendBuffer): TrendResult = TrendResult(
    total_events = b.sketch.totalCount(),
    top_garments = ranked(b.candidates).take(topK),
    event_types = ranked(b.eventTypes),
    colors = ranked(b.colors),
    styles = ranked(b.styles),
    zones = b.zoneEvents.toSeq.sortBy(_._1).map { case (z, n) =>
      ZoneActivity(z, n, b.zoneFitting.getOrElse(z, 0L))
    },
    sketch_width = b.sketch.width(),
    sketch_depth = b.sketch.depth(),
    sketch = b.sketch.toByteArray)

  override def bufferEncoder: Encoder[TrendBuffer] = Encoders.javaSerialization[TrendBuffer]
  override def outputEncoder: Encoder[TrendResult] = Encoders.product[TrendResult]

  /** Keeps the candidate list short: only the garments with the highest estimates stay. */
  private def prune(b: TrendBuffer): Unit = {
    val kept = b.candidates.toSeq.sortBy(-_._2).take(keepCandidates)
    b.candidates.clear()
    b.candidates ++= kept
    b.floor = kept.last._2
  }

  private def ranked(m: collection.Map[String, Long]): Seq[ItemCount] =
    m.toSeq.sortBy { case (k, n) => (-n, k) }.map { case (k, n) => ItemCount(k, n) }

  private def add(m: mutable.Map[String, Long], key: String, n: Long): Unit =
    if (key != null) m(key) = m.getOrElse(key, 0L) + n
}

object TrendAggregator {
  /** Every sketch must share one seed, otherwise sketches cannot be merged. */
  val Seed = 42
}
