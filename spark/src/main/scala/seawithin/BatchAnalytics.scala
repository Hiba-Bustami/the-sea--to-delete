package seawithin

import java.io.ByteArrayInputStream
import java.util.Date

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.mongodb.client.model.{Filters, Sorts}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import org.apache.spark.util.sketch.CountMinSketch
import org.bson.Document
import org.bson.types.Binary

/** STEP 5 of the pipeline: study the stored history with Spark SQL. Start reading at `run`.
  *
  *   in:    raw events and results in MongoDB
  *   out:   one document per question in `batch_insights`
  *   runs:  when a visitor presses "Run on the last hour" (see `supervise` in StreamingApp.scala)
  *
  * Each query answers one question and is saved as one document in `batch_insights`. */
object BatchAnalytics {
  private val HistoryMinutes = sys.env.getOrElse("BATCH_HISTORY_MINUTES", "60").toInt

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("the-sea-within-batch")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    run(spark)
    spark.stop()
  }

  def runSafely(spark: SparkSession): Unit =
    try run(spark) catch {
      case NonFatal(e) => status("failed", e.getMessage)
    }

  def run(spark: SparkSession): Unit = {
    status("running", "")
    val started = System.currentTimeMillis()
    registerViews(spark, new java.sql.Timestamp(started - HistoryMinutes * 60000L))

    // 1. Join events with the catalogue and count each step from view to purchase, per style.
    save("style_funnel", "Which styles turn interest into purchases?", spark.sql("""
      SELECT g.style,
             count_if(f.event_type = 'product_view')          AS views,
             count_if(f.event_type = 'fitting_room_activity') AS fittings,
             count_if(f.event_type = 'purchase')              AS purchases,
             count_if(f.event_type = 'return')                AS returns,
             round(100 * count_if(f.event_type = 'purchase')
                   / nullif(count_if(f.event_type = 'fitting_room_activity'), 0), 1) AS purchase_per_100_fittings,
             round(100 * count_if(f.event_type = 'return')
                   / nullif(count_if(f.event_type = 'purchase'), 0), 1) AS return_per_100_purchases
      FROM fashion f JOIN garments g ON f.garment_id = g.garment_id
      GROUP BY g.style ORDER BY purchase_per_100_fittings DESC"""))

    // 2. Take the 50 garments with most fittings and list those with the lowest purchase rate.
    save("tried_not_bought", "Which popular garments are tried on but not bought?", spark.sql("""
      WITH per_garment AS (
        SELECT garment_id,
               count_if(event_type = 'fitting_room_activity') AS fittings,
               count_if(event_type = 'purchase') AS purchases
        FROM fashion GROUP BY garment_id),
      popular AS (SELECT * FROM per_garment ORDER BY fittings DESC LIMIT 50)
      SELECT garment_id, fittings, purchases,
             round(100 * purchases / fittings, 1) AS purchase_per_100_fittings,
             round((SELECT 100 * sum(purchases) / sum(fittings) FROM per_garment), 1) AS store_average
      FROM popular WHERE fittings >= 30
      ORDER BY purchase_per_100_fittings, fittings DESC LIMIT 5"""))

    // 3. Split the period into two halves, rank the garments in each, and compare the ranks.
    save("rising_garments", "Which garments climbed the ranking most?", spark.sql("""
      WITH bounds AS (SELECT min(ts) AS lo, max(ts) AS hi FROM fashion),
      halves AS (
        SELECT garment_id, IF(ts < timestamp_millis((unix_millis(lo) + unix_millis(hi)) div 2), 1, 2) AS half
        FROM fashion CROSS JOIN bounds),
      counts AS (
        SELECT garment_id, count_if(half = 1) AS before, count_if(half = 2) AS after
        FROM halves GROUP BY garment_id),
      ranked AS (
        SELECT *, rank() OVER (ORDER BY before DESC) AS rank_before,
                  rank() OVER (ORDER BY after DESC)  AS rank_after
        FROM counts)
      SELECT garment_id, before, after, rank_before, rank_after, rank_before - rank_after AS places_gained
      FROM ranked WHERE rank_after <= 50 ORDER BY after - before DESC LIMIT 10"""))

    // 4. Join air quality and sales by zone and minute, then group the minutes by CO2 level.
    save("comfort_and_purchases", "Do people buy less when the air is stale?", spark.sql("""
      WITH air AS (
        SELECT zone_id, date_trunc('MINUTE', ts) AS minute, avg(co2_ppm) AS co2
        FROM environment GROUP BY zone_id, date_trunc('MINUTE', ts)),
      sales AS (
        SELECT zone_id, date_trunc('MINUTE', ts) AS minute,
               count_if(event_type = 'fitting_room_activity') AS fittings,
               count_if(event_type = 'purchase') AS purchases
        FROM fashion GROUP BY zone_id, date_trunc('MINUTE', ts))
      SELECT CASE WHEN co2 < 700 THEN 'under 700 ppm' WHEN co2 < 1000 THEN '700 to 999 ppm'
                  ELSE '1000 ppm or more' END AS co2_band,
             count(*) AS zone_minutes, sum(fittings) AS fittings, sum(purchases) AS purchases,
             round(100 * sum(purchases) / nullif(sum(fittings), 0), 1) AS purchase_per_100_fittings
      FROM air JOIN sales USING (zone_id, minute)
      GROUP BY 1 ORDER BY min(co2)"""))

    // 5. Count colours per zone and keep the first place of each zone.
    save("color_by_zone", "Which colour leads in each zone?", spark.sql("""
      SELECT zone_id, color_pref AS color, events, round(100 * events / total, 1) AS share_pct FROM (
        SELECT zone_id, color_pref, count(*) AS events,
               sum(count(*)) OVER (PARTITION BY zone_id) AS total,
               row_number() OVER (PARTITION BY zone_id ORDER BY count(*) DESC) AS place
        FROM fashion GROUP BY zone_id, color_pref)
      WHERE place = 1 ORDER BY events DESC"""))

    // 6. System tuning: 60 % of past values lie under the first threshold, 90 % under the second.
    save("suggested_thresholds", "Which activation thresholds fit the wearers we have seen?", spark.sql("""
      SELECT round(percentile_approx(activation, 0.60, 10000), 2) AS threshold_low,
             round(percentile_approx(activation, 0.90, 10000), 2) AS threshold_high,
             count(*) AS windows
      FROM activation"""))

    // 7. The same question as the live ranking, for a longer period.
    longTermTop(spark, started)
    spark.catalog.uncacheTable("fashion")
    status("done", s"${(System.currentTimeMillis() - started) / 1000.0} s over the last $HistoryMinutes minutes")
  }

  // ---------------------------------------------------------------- long-term top garments

  /** Adds up the stored one-minute sketches instead of scanning every raw event, then checks
    * the answer against an exact GROUP BY over the same minutes. */
  private def longTermTop(spark: SparkSession, started: Long): Unit = {
    import spark.implicits._
    val t0 = System.nanoTime()
    // Later windows may still change. Counted from the start of the job, because the exact counts
    // use the events that were read then.
    val closed = new Date(started - 120000)
    val newest = Mongo.collection("window_sketches").find(Filters.lte("window_start", closed))
      .sort(Sorts.descending("window_start")).first()
    if (newest != null) {
      // Only sketches of equal size can be added, and the minutes must be consecutive.
      val docs = Mongo.collection("window_sketches").find(Filters.lte("window_start", closed))
        .sort(Sorts.descending("window_start")).limit(HistoryMinutes).asScala.toSeq
        .zipWithIndex.takeWhile { case (d, i) =>
          d.getInteger("width") == newest.getInteger("width") &&
          d.getDate("window_start").getTime == newest.getDate("window_start").getTime - i * 60000L
        }.map(_._1)
      val from = docs.last.getDate("window_start")
      val until = new Date(newest.getDate("window_start").getTime + 60000)
      val merged = docs.map(d => CountMinSketch.readFrom(new ByteArrayInputStream(d.get("sketch", classOf[Binary]).getData)))
        .reduce((a, b) => a.mergeInPlace(b))
      val candidates = Mongo.collection("fashion_trends")
        .find(Filters.in("_id", docs.map(_.get("_id")).asJava)).asScala
        .flatMap(_.getList("top_garments", classOf[Document]).asScala.map(_.getString("name"))).toSet
      val top = candidates.toSeq.map(g => g -> merged.estimateCount(g)).sortBy(-_._2).take(10)
      val sketchMs = (System.nanoTime() - t0) / 1e6

      val t1 = System.nanoTime()
      val exact = spark.table("fashion")
        .where(col("ts") >= lit(new java.sql.Timestamp(from.getTime)) && col("ts") < lit(new java.sql.Timestamp(until.getTime)))
        .groupBy("garment_id").count().cache()
      val exactTop = exact.orderBy(desc("count"), col("garment_id")).limit(10).as[(String, Long)].collect()
      val exactMs = (System.nanoTime() - t1) / 1e6
      val exactOf = exact.where(col("garment_id").isin(top.map(_._1): _*)).as[(String, Long)].collect().toMap
      exact.unpersist()

      val rows = top.map { case (g, n) =>
        val e = exactOf.getOrElse(g, 0L)
        (g, n, e, if (e == 0) 0.0 else math.round(1000.0 * (n - e) / e) / 10.0)
      }.toDF("garment_id", "estimated", "exact", "error_pct")
      save("long_term_top", "Top garments over a longer period, from merged sketches", rows,
        new Document("minutes", docs.size).append("events", merged.totalCount())
          .append("sketch_ms", sketchMs).append("exact_ms", exactMs)
          .append("same_top10", top.map(_._1).toSet.intersect(exactTop.map(_._1).toSet).size))
    }
  }

  // ---------------------------------------------------------------- helpers

  /** Makes the MongoDB collections available as tables for Spark SQL. */
  private def registerViews(spark: SparkSession, since: java.sql.Timestamp): Unit = {
    // The filter on ts is pushed down to MongoDB, where it uses the ts index.
    def recent(name: String, schema: StructType) = Mongo.read(spark, name, schema).where(col("ts") >= lit(since))
    def stored(s: StructType) = StructType(s.filterNot(f => f.name == "timestamp" || f.name == "event_id"))
      .add("ts", TimestampType)
    recent("fashion_events", stored(Schemas.fashion))
      .select("ts", "garment_id", "event_type", "color_pref", "zone_id").createOrReplaceTempView("fashion")
    spark.catalog.cacheTable("fashion", StorageLevel.MEMORY_AND_DISK) // six queries read it
    recent("environment_events", stored(Schemas.environment)).createOrReplaceTempView("environment")
    Mongo.read(spark, "garments", new StructType().add("_id", StringType).add("style", StringType).add("color", StringType))
      .withColumnRenamed("_id", "garment_id").createOrReplaceTempView("garments")
    Mongo.read(spark, "activation_states", new StructType().add("activation", DoubleType).add("window_start", TimestampType))
      .where(col("window_start") >= lit(since)).createOrReplaceTempView("activation")
  }

  /** Runs the query and stores its rows as one document. The results are small. */
  private def save(name: String, question: String, df: DataFrame, extra: Document = new Document()): Unit = {
    val rows = df.collect().toSeq.map { r: Row =>
      val d = new Document()
      df.columns.foreach(c => d.append(c, r.getAs[Any](c) match {
        case n: java.math.BigDecimal => n.doubleValue()
        case other                   => other
      }))
      d
    }
    Mongo.upsertDocuments("batch_insights", Seq(new Document("_id", name).append("question", question)
      .append("rows", Mongo.list(rows)).append("details", extra).append("computed_at", Mongo.now())))
  }

  /** Tells the interface whether the batch job is running, done or failed. */
  private def status(state: String, message: String): Unit =
    Mongo.upsertDocuments("control", Seq(new Document("_id", "batch_status")
      .append("state", state).append("message", message).append("at", Mongo.now())))
}
