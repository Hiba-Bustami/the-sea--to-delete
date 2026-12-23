package seawithin

import org.apache.spark.sql.types._

// The shapes of the data: what arrives from Kafka (Schemas, FashionEvent) and what the trends
// query produces (TrendResult). Used by the other files, does nothing by itself.

/** One parsed message from the `fashion_events` topic. `ts` is the event time. */
case class FashionEvent(
    event_id: String,
    ts: java.sql.Timestamp,
    customer_id: String,
    garment_id: String,
    event_type: String,
    color_pref: String,
    style_pref: String,
    zone_id: String)

/** A name with a count, used for every ranking in a trend document. */
case class ItemCount(name: String, count: Long)

/** How busy one zone was in a window. */
case class ZoneActivity(zone_id: String, events: Long, fitting_room: Long)

/** The result of one fashion window. Stored as one MongoDB document. */
case class TrendResult(
    total_events: Long,
    top_garments: Seq[ItemCount], // estimated by the Count-Min Sketch
    event_types: Seq[ItemCount],  // exact, only 5 possible values
    colors: Seq[ItemCount],       // exact, only 8 possible values
    styles: Seq[ItemCount],       // exact, only 6 possible values
    zones: Seq[ZoneActivity],     // exact, only 6 zones
    sketch_width: Int,
    sketch_depth: Int,
    sketch: Array[Byte])

/** JSON shapes of the three Kafka topics. A field that is missing in a message becomes null. */
object Schemas {
  val fashion: StructType = new StructType()
    .add("event_id", StringType)
    .add("timestamp", StringType)
    .add("customer_id", StringType)
    .add("garment_id", StringType)
    .add("event_type", StringType)
    .add("color_pref", StringType)
    .add("style_pref", StringType)
    .add("zone_id", StringType)

  val environment: StructType = new StructType()
    .add("sensor_id", StringType)
    .add("timestamp", StringType)
    .add("zone_id", StringType)
    .add("light_lux", DoubleType)
    .add("temperature_c", DoubleType)
    .add("humidity_pct", DoubleType)
    .add("noise_db", DoubleType)
    .add("co2_ppm", DoubleType)
    .add("occupancy", IntegerType)

  val wearable: StructType = new StructType()
    .add("device_id", StringType)
    .add("timestamp", StringType)
    .add("heart_rate_bpm", DoubleType)
    .add("hrv_ms", DoubleType)
    .add("movement_accel", DoubleType)
    .add("eda_us", DoubleType)
    .add("skin_temp_c", DoubleType)
}
