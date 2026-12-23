package seawithin

import java.io.PrintWriter

import scala.collection.mutable

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.util.SizeEstimator
import org.apache.spark.util.sketch.CountMinSketch

/** Compares the Count-Min Sketch and HyperLogLog++ with exact counting on the same events.
  *
  *   SketchBenchmark <fashion_events.jsonl> <sketch.csv> <hyperloglog.csv>
  *
  * Both methods run on one thread over the same in-memory array, so the times are comparable. */
object SketchBenchmark {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("sketch-benchmark").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    val keys = spark.read.schema(Schemas.fashion).json(args(0))
      .where(col("garment_id").isNotNull).select("garment_id").as[String].collect()

    def exactCount(): mutable.HashMap[String, Long] = {
      val m = mutable.HashMap.empty[String, Long]
      keys.foreach(k => m(k) = m.getOrElse(k, 0L) + 1)
      m
    }
    def sketch(p: SketchParams): CountMinSketch = {
      val s = CountMinSketch.create(p.depth, p.width, TrendAggregator.Seed)
      keys.foreach(s.addString)
      s
    }

    val exact = exactCount()
    val exactBytes = SizeEstimator.estimate(exact)
    val exactMs = median(() => exactCount())
    val exactTop = exact.toSeq.sortBy { case (k, n) => (-n, k) }.take(10)

    val out = new PrintWriter(args(1))
    out.println("epsilon,width,depth,sketch_bytes,exact_bytes,sketch_ms,exact_ms,events,distinct," +
      "bound,mean_error,p99_error,max_error,within_bound_pct,top10_error_pct,top10_recall")
    Seq(0.05, 0.02, 0.01, 0.005, 0.002, 0.001, 0.0005, 0.0002).foreach { epsilon =>
      val p = SketchParams(epsilon, Settings.Delta)
      val ms = median(() => sketch(p))
      val s = sketch(p)
      val errors = exact.toSeq.map { case (k, n) => s.estimateCount(k) - n }.sorted
      require(errors.head >= 0, "a Count-Min Sketch must never undercount")
      val bound = epsilon * keys.length
      val within = 100.0 * errors.count(_ <= bound) / errors.size
      val topError = exactTop.map { case (k, n) => 100.0 * (s.estimateCount(k) - n) / n }.sum / exactTop.size
      val estimatedTop = exact.keys.toSeq.map(k => k -> s.estimateCount(k)).sortBy { case (k, n) => (-n, k) }.take(10)
      val recall = estimatedTop.map(_._1).toSet.intersect(exactTop.map(_._1).toSet).size
      out.println(Seq(epsilon, p.width, p.depth, p.bytes, exactBytes, f"$ms%.1f", f"$exactMs%.1f", keys.length,
        exact.size, f"$bound%.0f", f"${errors.sum.toDouble / errors.size}%.2f",
        errors((errors.size * 0.99).toInt), errors.last, f"$within%.3f", f"$topError%.3f", recall).mkString(","))
    }
    out.close()
    hyperLogLog(spark, args(0), args(2))
    spark.stop()
  }

  /** Unique customers: Spark's approx_count_distinct against an exact count. */
  private def hyperLogLog(spark: SparkSession, input: String, output: String): Unit = {
    val customers = spark.read.schema(Schemas.fashion).json(input).select("customer_id").cache()
    val exact = customers.distinct().count()
    val out = new PrintWriter(output)
    out.println("accepted_deviation,registers,exact,estimate,error_pct,estimate_ms,exact_ms")
    val exactMs = median(() => customers.agg(count_distinct(col("customer_id"))).head())
    Seq(0.05, 0.02, 0.01).foreach { deviation =>
      def estimate() = customers.agg(approx_count_distinct("customer_id", deviation)).head().getLong(0)
      // Spark rounds the number of registers m up to a power of two, from deviation = 1.106 / sqrt(m).
      val registers = 1 << math.ceil(2 * math.log(1.106 / deviation) / math.log(2)).toInt
      val n = estimate()
      out.println(Seq(deviation, registers, exact, n, f"${100.0 * (n - exact) / exact}%.2f",
        f"${median(() => estimate())}%.0f", f"$exactMs%.0f").mkString(","))
    }
    out.close()
  }

  /** Median of seven runs after three warm-up runs. */
  private def median(work: () => Any): Double = {
    (1 to 3).foreach(_ => work())
    val times = (1 to 7).map { _ => val t = System.nanoTime(); work(); (System.nanoTime() - t) / 1e6 }
    times.sorted.apply(3)
  }
}
