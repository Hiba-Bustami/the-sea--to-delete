package seawithin

import java.util.Date

import scala.jdk.CollectionConverters._

import com.mongodb.client.{MongoClient, MongoClients, MongoCollection, MongoDatabase}
import com.mongodb.client.model.{Filters, ReplaceOneModel, ReplaceOptions}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.StructType
import org.bson.Document

/** STEP 4, writing to and reading from the database. The collections are described in
  * docs/STORAGE.md.
  *
  * MongoDB access. DataFrames go through the MongoDB Spark Connector; the few small
  * documents the driver needs (settings, commands, metrics) use the Java driver. */
object Mongo {
  val uri: String = sys.env.getOrElse("MONGO_URI", "mongodb://localhost:27018")
  val database: String = sys.env.getOrElse("MONGO_DB", "sea_within")

  private lazy val client: MongoClient = MongoClients.create(uri)
  lazy val db: MongoDatabase = client.getDatabase(database)

  def collection(name: String): MongoCollection[Document] = db.getCollection(name)

  /** Replace-or-insert by `_id`. If Spark repeats a micro-batch after a failure, the same
    * documents are written again and nothing is counted twice. */
  def upsert(df: DataFrame, name: String): Unit =
    df.write.format("mongodb").mode("append")
      .option("connection.uri", uri).option("database", database).option("collection", name)
      .option("operationType", "replace").option("idFieldList", "_id").option("ordered", "false")
      .save()

  /** Loads a collection as a DataFrame. The schema is given, so Spark need not guess it. */
  def read(spark: SparkSession, name: String, schema: StructType): DataFrame =
    spark.read.format("mongodb").schema(schema)
      .option("connection.uri", uri).option("database", database).option("collection", name)
      .load()

  /** Replace-or-insert for a handful of documents. */
  def upsertDocuments(name: String, docs: Seq[Document]): Unit = if (docs.nonEmpty) {
    val writes = docs.map(d =>
      new ReplaceOneModel[Document](Filters.eq("_id", d.get("_id")), d, new ReplaceOptions().upsert(true)))
    collection(name).bulkWrite(writes.asJava)
  }

  def list(items: Seq[Document]): java.util.List[Document] = items.asJava
  def now(): Date = new Date()
}

/** Settings a visitor can change from the interface while the system runs. */
case class Settings(
    epsilon: Double, thresholdLow: Double, thresholdHigh: Double, co2Limit: Double,
    overrides: Map[String, String], batchRequestedAt: Long)

object Settings {
  val Delta = 0.01

  /** Reads the settings. If one is missing, its default is used. */
  def load(): Settings = {
    val d = Option(Mongo.collection("control").find(Filters.eq("_id", "settings")).first())
      .getOrElse(new Document())
    def num(key: String, default: Double): Double = d.get(key) match {
      case n: Number => n.doubleValue()
      case _         => default
    }
    val overrides = Option(d.get("garment_overrides", classOf[Document]))
      .map(_.asScala.collect { case (k, v: String) => k -> v }.toMap).getOrElse(Map.empty)
    Settings(num("epsilon", 0.001), num("threshold_low", 0.35), num("threshold_high", 0.65),
      num("co2_limit", 1000), overrides, num("batch_requested_at", 0).toLong)
  }
}
