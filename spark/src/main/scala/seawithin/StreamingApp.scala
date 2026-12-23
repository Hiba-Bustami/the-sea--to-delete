package seawithin

import java.time.Instant
import java.util.Date

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.mongodb.client.model.{Filters, Sorts}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, StreamingQueryListener, Trigger}
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel
import org.bson.Document

/** STEP 3 of the pipeline: analyse events while they arrive. Start reading at `main`.
  *
  *   in:    the three Kafka topics, filled by producer/producer.py
  *   out:   results and design commands in MongoDB
  *   next:  web/app.py shows them, BatchAnalytics.scala studies the stored history
  *
  * A "query" here never ends. Every few seconds Spark takes the new messages (a micro-batch),
  * updates its results and writes them. These queries run side by side:
  *
  *   archive-*   raw events, append, one MongoDB document per event
  *   trends      60 s window, 20 s slide, 20 s watermark, Count-Min Sketch + HyperLogLog++
  *   space       30 s window, 10 s slide, 20 s watermark, per zone, then interior commands
  *   activation  30 s window, 10 s slide, 20 s watermark, per device, then garment commands
  */
object StreamingApp {
  private val kafkaServers = sys.env.getOrElse("KAFKA_SERVERS", "localhost:29092")
  private val checkpoints = sys.env.getOrElse("CHECKPOINT_DIR", "/tmp/sea-within-checkpoints")

  // Window: how much time one result covers. Slide: how often a new window starts.
  // Watermark: how late an event may be and still count.
  private val Watermark = "20 seconds"
  private val TrendWindow = "60 seconds"
  private val TrendSlide = "20 seconds"
  private val SpaceWindow = "30 seconds"
  private val SpaceSlide = "10 seconds"

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("the-sea-within")
      .config("spark.sql.shuffle.partitions", "2") // few groups per window, so few state partitions
      .config("spark.scheduler.mode", "FAIR")      // a long batch job must not hold up the streams
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.streams.addListener(MetricsListener)

    // Start all queries. Each one runs on its own and reads Kafka at its own pace.
    Seq("fashion_events" -> Schemas.fashion, "environment_events" -> Schemas.environment,
      "wearable_events" -> Schemas.wearable).foreach { case (topic, schema) => archive(spark, topic, schema) }
    spaceConditions(spark)
    physiologicalActivation(spark)
    // If one query fails, for example because the computer was asleep, end the whole program.
    // Docker starts it again and it continues from its checkpoints. An exception alone would only
    // end this thread, and the other queries would keep the broken program alive.
    try supervise(spark) catch {
      case NonFatal(e) =>
        System.err.println(s"Restarting because a query failed: ${e.getMessage}")
        Runtime.getRuntime.halt(1)
    }
  }

  // ---------------------------------------------------------------- reading from Kafka

  /** Opens one topic as an endless table with the columns of `schema` and the event time `ts`. */
  private def readTopic(
      spark: SparkSession, topic: String, schema: StructType, fromMillis: Option[Long] = None): DataFrame = {
    // Spark is the Kafka consumer. It reads all partitions of the topic in parallel and keeps its
    // position (the offsets) in the checkpoint folder, not in Kafka.
    val reader = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", kafkaServers)
      .option("subscribe", topic)
      .option("failOnDataLoss", "false")
      .option("maxOffsetsPerTrigger", "200000") // limits the first batch after a pause
    val started = fromMillis match {
      case Some(ms) =>
        reader.option("startingTimestamp", ms.toString)
          .option("startingOffsetsByTimestampStrategy", "latest")
      case None => reader.option("startingOffsets", "earliest") // only used without a checkpoint
    }
    // A Kafka message is only bytes. Turn it into text, then into columns using the schema.
    started.load()
      .select(from_json(col("value").cast("string"), schema).as("e"))
      .select("e.*")
      .withColumn("ts", to_timestamp(col("timestamp")))
      .drop("timestamp")
      .where(col("ts").isNotNull) // drops malformed JSON
  }

  /** Starts a query. `foreachBatch` hands us the result of each small batch as a normal
    * DataFrame, so one batch can be written to several collections. */
  private def start(df: DataFrame, name: String, seconds: Int, mode: OutputMode, checkpoint: String)(
      write: (DataFrame, Long) => Unit): StreamingQuery =
    df.writeStream.queryName(name).outputMode(mode)
      .trigger(Trigger.ProcessingTime(s"$seconds seconds"))
      .option("checkpointLocation", s"$checkpoints/$checkpoint")
      .foreachBatch(write)
      .start()

  // ---------------------------------------------------------------- 1. raw history

  /** `_id` comes from the event itself, so a repeated event replaces itself. */
  private def archive(spark: SparkSession, topic: String, schema: StructType): Unit = {
    val events = readTopic(spark, topic, schema)
    // Give each event an _id. The same event always gets the same _id.
    val withId = topic match {
      case "fashion_events" => events.withColumnRenamed("event_id", "_id")
      case "environment_events" => events.withColumn("_id", concat_ws("|", col("sensor_id"), col("ts")))
      case _ => events.withColumn("_id", concat_ws("|", col("device_id"), col("ts")))
    }
    val seconds = if (topic == "fashion_events") 3 else 5
    start(withId, s"archive-$topic", seconds, OutputMode.Append(), s"archive-$topic") { (batch, _) =>
      batch.persist(StorageLevel.MEMORY_AND_DISK)
      Mongo.upsert(batch, topic)
      recordLatency(batch, topic)
      batch.unpersist()
    }
  }

  /** End-to-end latency: from the event's own timestamp until it is stored in MongoDB. */
  private def recordLatency(batch: DataFrame, topic: String): Unit = {
    val storedAt = System.currentTimeMillis()
    val row = batch
      .select((lit(storedAt) - unix_millis(col("ts"))).as("ms"))
      .agg(count("*"), expr("percentile_approx(ms, array(0.5, 0.95), 1000)")).head()
    if (row.getLong(0) > 0) {
      val p = row.getSeq[Long](1)
      Mongo.collection("pipeline_metrics").insertOne(new Document("query", s"latency-$topic")
        .append("ts", Mongo.now()).append("events", row.getLong(0))
        .append("p50_ms", p(0)).append("p95_ms", p(1)))
    }
  }

  // ---------------------------------------------------------------- 2. fashion trends

  /** Restarted by `supervise` when the visitor picks another sketch size.
    * Windows that opened before `fromMillis` would be incomplete, so they are not written. */
  private def fashionTrends(spark: SparkSession, epsilon: Double, fromMillis: Long): StreamingQuery = {
    import spark.implicits._
    val params = SketchParams(epsilon, Settings.Delta)
    val trend = udaf(new TrendAggregator(params))
    val columns = Seq("event_id", "ts", "customer_id", "garment_id", "event_type",
      "color_pref", "style_pref", "zone_id").map(col)

    // Every event belongs to three windows, because a 60 s window starts every 20 s.
    // The watermark tells Spark how long to wait for late events before it forgets a window.
    val windows = readTopic(spark, "fashion_events", Schemas.fashion, Some(fromMillis))
      .withWatermark("ts", Watermark)
      .groupBy(window(col("ts"), TrendWindow, TrendSlide).as("w"))
      .agg(
        trend(columns: _*).as("r"),
        approx_count_distinct("customer_id", 0.02).as("unique_customers"),
        max("ts").as("last_event"))

    start(windows, "trends", 3, OutputMode.Update(), s"trends-${params.width}-$fromMillis") { (batch, _) =>
      batch.persist(StorageLevel.MEMORY_AND_DISK)
      val rows = batch.where(col("w.start") >= lit(new java.sql.Timestamp(fromMillis)))
        .withColumn("_id", unix_millis(col("w.start")))
      Mongo.upsert(rows.select(
        col("_id"), col("w.start").as("window_start"), col("w.end").as("window_end"),
        col("r.total_events"), col("unique_customers"), col("r.top_garments"), col("r.event_types"),
        col("r.colors"), col("r.styles"), col("r.zones"),
        struct(lit(epsilon).as("epsilon"), lit(Settings.Delta).as("delta"),
          col("r.sketch_width").as("width"), col("r.sketch_depth").as("depth"),
          lit(params.bytes).as("bytes")).as("sketch"),
        col("last_event"), current_timestamp().as("updated_at")), "fashion_trends")
      // Windows that start on a full minute do not overlap, so batch jobs can add them up.
      Mongo.upsert(rows.where(second(col("w.start")) === 0).select(
        col("_id"), col("w.start").as("window_start"), col("r.total_events"),
        col("r.sketch_width").as("width"), col("r.sketch_depth").as("depth"), col("r.sketch")),
        "window_sketches")
      batch.unpersist()
    }
  }

  // ---------------------------------------------------------------- 3. space conditions

  /** How is the room? One result per zone, refreshed every two seconds. */
  private def spaceConditions(spark: SparkSession): StreamingQuery = {
    val measures = Seq("light_lux", "temperature_c", "humidity_pct", "noise_db", "co2_ppm", "occupancy")
    val stats = measures.map(m =>
      struct(avg(m).as("avg"), min(m).as("min"), max(m).as("max")).as(m))

    // One row per zone and window, with average, minimum and maximum of each measure.
    val windows = readTopic(spark, "environment_events", Schemas.environment)
      .withWatermark("ts", Watermark)
      .groupBy(window(col("ts"), SpaceWindow, SpaceSlide).as("w"), col("zone_id"))
      .agg(count("*").as("readings"), stats :+ max("ts").as("last_event"): _*)

    start(windows, "space", 2, OutputMode.Update(), "space") { (batch, _) =>
      batch.persist(StorageLevel.MEMORY_AND_DISK)
      Mongo.upsert(batch.select(
        concat_ws("|", col("zone_id"), unix_millis(col("w.start"))).as("_id") +:
          Seq(col("zone_id"), col("w.start").as("window_start"), col("w.end").as("window_end"),
            col("readings"), col("last_event")) ++: measures.map(col): _*), "space_conditions")
      interiorCommands(batch)
      batch.unpersist()
    }
  }

  /** Decides light, ventilation and art of each zone from its newest window. */
  private def interiorCommands(batch: DataFrame): Unit = {
    val settings = Settings.load()
    val zones = Mongo.collection("zones").find().asScala.map(z => z.getString("_id") -> z).toMap
    val trend = Option(Mongo.collection("fashion_trends").find(Filters.gt("total_events", 0))
      .sort(Sorts.descending("window_start")).first())
    val activity = trend.toSeq.flatMap(_.getList("zones", classOf[Document]).asScala)
      .map(z => z.getString("zone_id") -> z.getLong("events").doubleValue()).toMap
    // 1.0 will mean "as busy as an average zone", so the event rate does not matter.
    val average = if (activity.isEmpty) 1.0 else activity.values.sum / zones.size

    val latest = batch.where(col("readings") >= 5)
      .select(col("zone_id"), col("w.start").as("start"), col("last_event"), col("occupancy.avg").as("occupancy"),
        col("light_lux.avg").as("lux"), col("co2_ppm.avg").as("co2"), col("temperature_c.avg").as("temp"))
      .collect().groupBy(_.getAs[String]("zone_id")).values
      .map(_.maxBy(_.getAs[java.sql.Timestamp]("start").getTime))

    // The state now is needed to avoid flicker and to notice changes.
    val before = currentStates("interior")
    val commands = latest.toSeq.flatMap { r =>
      val id = r.getAs[String]("zone_id")
      zones.get(id).map { zone =>
        val c = DesignRules.interior(
          r.getAs[Double]("occupancy") / zone.get("capacity", classOf[Number]).doubleValue(),
          activity.getOrElse(id, 0.0) / average, r.getAs[Double]("lux"), r.getAs[Double]("co2"),
          r.getAs[Double]("temp"), settings.co2Limit, before.get(s"interior:$id").map(_.takeWhile(_ != '/')))
        command("interior", id, id, r.getAs[java.sql.Timestamp]("last_event"),
          state = s"${c.atmosphere}/${c.ventilation}", c.reason, new Document("atmosphere", c.atmosphere)
            .append("light_color", c.light_color).append("light_brightness", c.light_brightness)
            .append("ventilation", c.ventilation).append("energy", c.energy)
            .append("digital_art", new Document("scene", c.art_scene).append("speed", c.art_speed)))
      }
    }
    publish(before, commands)
  }

  // ---------------------------------------------------------------- 4. physiological activation

  /** How strongly does each wearer's body react, compared with that wearer at rest? */
  private def physiologicalActivation(spark: SparkSession): StreamingQuery = {
    // Stream-static join: the registry says who wears what, where, and their resting values.
    val devices = spark.createDataFrame(
      Mongo.collection("devices").find().asScala.toSeq.map { d =>
        val b = d.get("baseline", classOf[Document])
        (d.getString("_id"), d.getString("garment_id"), d.getString("zone_id"),
          b.get("hr", classOf[Number]).doubleValue(), b.get("hrv", classOf[Number]).doubleValue(),
          b.get("eda", classOf[Number]).doubleValue())
      }).toDF("device_id", "garment_id", "zone_id", "base_hr", "base_hrv", "base_eda")

    val activation = udf((hr: Double, hrv: Double, eda: Double, move: Double, bHr: Double, bHrv: Double, bEda: Double) =>
      DesignRules.activation(hr, hrv, eda, move, Baseline(bHr, bHrv, bEda)))

    // Average each signal over the window, add what we know about the wearer, compute the score.
    val windows = readTopic(spark, "wearable_events", Schemas.wearable)
      .withWatermark("ts", Watermark)
      .groupBy(window(col("ts"), SpaceWindow, SpaceSlide).as("w"), col("device_id"))
      .agg(count("*").as("readings"), avg("heart_rate_bpm").as("heart_rate_bpm"), avg("hrv_ms").as("hrv_ms"),
        avg("movement_accel").as("movement_accel"), avg("eda_us").as("eda_us"),
        avg("skin_temp_c").as("skin_temp_c"), max("ts").as("last_event"))
      .join(broadcast(devices), "device_id")
      .withColumn("activation", activation(col("heart_rate_bpm"), col("hrv_ms"), col("eda_us"),
        col("movement_accel"), col("base_hr"), col("base_hrv"), col("base_eda")))

    start(windows, "activation", 2, OutputMode.Update(), "activation") { (batch, _) =>
      batch.persist(StorageLevel.MEMORY_AND_DISK)
      Mongo.upsert(batch.select(
        concat_ws("|", col("device_id"), unix_millis(col("w.start"))).as("_id"),
        col("device_id"), col("garment_id"), col("zone_id"),
        col("w.start").as("window_start"), col("w.end").as("window_end"), col("readings"),
        col("heart_rate_bpm"), col("hrv_ms"), col("movement_accel"), col("eda_us"), col("skin_temp_c"),
        col("activation"), col("last_event")), "activation_states")
      garmentCommands(batch)
      batch.unpersist()
    }
  }

  /** Decides colour, brightness and pattern of each garment from its newest window. */
  private def garmentCommands(batch: DataFrame): Unit = {
    val settings = Settings.load()
    val latest = batch.where(col("readings") >= 5)
      .select(col("device_id"), col("garment_id"), col("w.start").as("start"), col("last_event"), col("activation"))
      .collect().groupBy(_.getAs[String]("device_id")).values
      .map(_.maxBy(_.getAs[java.sql.Timestamp]("start").getTime))

    val before = currentStates("garment")
    publish(before, latest.toSeq.map { r =>
      val device = r.getAs[String]("device_id")
      val value = r.getAs[Double]("activation")
      val c = DesignRules.garment(value, settings.thresholdLow, settings.thresholdHigh,
        settings.overrides.get(device), before.get(s"garment:$device"))
      command("garment", device, r.getAs[String]("garment_id"), r.getAs[java.sql.Timestamp]("last_event"),
        state = c.level, c.reason, new Document("level", c.level).append("color", c.color)
          .append("led_brightness", c.led_brightness).append("pattern", c.pattern).append("activation", value))
    })
  }

  // ---------------------------------------------------------------- design commands

  /** Builds one command document. `reaction_ms` is the time since the newest signal behind it. */
  private def command(kind: String, target: String, subject: String, lastEvent: java.sql.Timestamp,
      state: String, reason: String, output: Document): Document = {
    val now = System.currentTimeMillis()
    new Document("_id", s"$kind:$target").append("kind", kind).append("target_id", target)
      .append("subject_id", subject).append("state", state).append("output", output).append("reason", reason)
      .append("issued_at", new Date(now)).append("reaction_ms", now - lastEvent.getTime)
  }

  /** Command id -> the state its target is in now. */
  private def currentStates(kind: String): Map[String, String] =
    Mongo.collection("design_commands").find(Filters.eq("kind", kind)).asScala
      .map(d => d.getString("_id") -> d.getString("state")).toMap

  /** `design_commands` holds one current command per target. A copy goes to
    * `command_history` only when the target's state changes. */
  private def publish(before: Map[String, String], commands: Seq[Document]): Unit = if (commands.nonEmpty) {
    val changed = commands.filter(c => !before.get(c.getString("_id")).contains(c.getString("state")))
    Mongo.upsertDocuments("design_commands", commands)
    if (changed.nonEmpty) Mongo.collection("command_history").insertMany(changed.map { c =>
      val copy = new Document(c)
      copy.remove("_id")
      copy.append("previous_state", before.getOrElse(c.getString("_id"), null))
    }.asJava)
  }

  // ---------------------------------------------------------------- supervision

  /** Watches the settings: restarts `trends` when the sketch size changes and runs the
    * Spark SQL analytics when the visitor asks for them. */
  private def supervise(spark: SparkSession): Unit = {
    var epsilon = Settings.load().epsilon
    var trends = fashionTrends(spark, epsilon, resumePoint(epsilon))
    var lastBatchRequest = Settings.load().batchRequestedAt
    var batchJob: Option[Thread] = None

    while (true) {
      Thread.sleep(1000)
      // Stop on any failed query. Docker restarts the job, which resumes from its checkpoints.
      MetricsListener.failure.foreach(m => throw new RuntimeException(m))
      val s = Settings.load()
      if (s.epsilon != epsilon) {
        trends.stop()
        epsilon = s.epsilon
        trends = fashionTrends(spark, epsilon, newStart(epsilon))
      }
      if (s.batchRequestedAt > lastBatchRequest && !batchJob.exists(_.isAlive)) {
        lastBatchRequest = s.batchRequestedAt
        val t = new Thread(() => BatchAnalytics.runSafely(spark), "batch-analytics")
        t.start()
        batchJob = Some(t)
      }
    }
  }

  /** After an ordinary restart the same checkpoint is used again. */
  private def resumePoint(epsilon: Double): Long =
    Option(Mongo.collection("control").find(Filters.eq("_id", "trend_query")).first())
      .filter(_.getDouble("epsilon") == epsilon).map(_.getLong("from").longValue())
      .getOrElse(newStart(epsilon))

  /** Goes back one minute, to a slide boundary, so that the current windows are refilled. */
  private def newStart(epsilon: Double): Long = {
    val from = (Instant.now().toEpochMilli - 60000) / 20000 * 20000
    Mongo.upsertDocuments("control", Seq(
      new Document("_id", "trend_query").append("epsilon", epsilon).append("from", from)))
    from
  }
}

/** Saves the progress report of every micro-batch, for the health panel and the benchmarks. */
object MetricsListener extends StreamingQueryListener {
  @volatile var failure: Option[String] = None

  override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit = ()
  override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit =
    e.exception.foreach(m => failure = Some(m))

  override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit = {
    val p = e.progress
    if (p.numInputRows > 0) {
      val state = p.stateOperators.headOption
      Mongo.collection("pipeline_metrics").insertOne(new Document("query", p.name)
        .append("ts", Mongo.now())
        .append("input_rows", p.numInputRows)
        .append("batch_ms", p.durationMs.get("triggerExecution").longValue())
        .append("processed_per_s", p.processedRowsPerSecond)
        .append("state_bytes", state.map(_.memoryUsedBytes).getOrElse(0L))
        .append("dropped_late", state.map(_.numRowsDroppedByWatermark).getOrElse(0L)))
    }
  }
}
