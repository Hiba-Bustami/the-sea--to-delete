package seawithin

import java.sql.Timestamp

import scala.util.Random

import org.scalatest.funsuite.AnyFunSuite

class SeaWithinSpec extends AnyFunSuite {
  private def event(garment: String, kind: String = "product_view") =
    FashionEvent("e", new Timestamp(0), "c", garment, kind, "blue", "flowing", "atrium")

  test("sketch size follows the derivation") {
    val p = SketchParams(0.001, 0.01)
    assert(p.width == 2719 && p.depth == 5 && p.bytes == 108760)
  }

  test("estimates never undercount and stay inside the error bound") {
    val params = SketchParams(0.005, 0.01)
    val agg = new TrendAggregator(params)
    val rnd = new Random(7)
    val keys = Seq.fill(40000)(s"g${math.pow(rnd.nextDouble(), 4).*(5000).toInt}")
    val exact = keys.groupBy(identity).view.mapValues(_.size.toLong).toMap
    // Four partitions are sketched separately and merged, as Spark does.
    val merged = keys.grouped(10000).map(_.map(event(_)).foldLeft(agg.zero)(agg.reduce))
      .reduce(agg.merge)
    val errors = exact.map { case (k, n) => merged.sketch.estimateCount(k) - n }
    assert(errors.forall(_ >= 0))
    assert(errors.count(_ > params.epsilon * keys.size).toDouble / errors.size <= params.delta)
    val top = agg.finish(merged)
    assert(top.total_events == keys.size)
    assert(top.top_garments.head.name == exact.maxBy(_._2)._1)
  }

  test("fitting-room activity is counted per zone") {
    val agg = new TrendAggregator(SketchParams(0.01, 0.01))
    val b = Seq(event("a", "fitting_room_activity"), event("b")).foldLeft(agg.zero)(agg.reduce)
    assert(agg.finish(b).zones == Seq(ZoneActivity("atrium", 2, 1)))
  }

  test("garment moves from soft blue to bright purple as activation rises") {
    def level(a: Double) = DesignRules.garment(a, 0.35, 0.65, None).level
    assert(Seq(0.1, 0.5, 0.9).map(level) == Seq("soft_blue", "blue_purple", "bright_purple"))
    assert(DesignRules.garment(0.1, 0.35, 0.65, Some("bright_purple")).level == "bright_purple")
  }

  test("a value close to a threshold keeps the previous level") {
    def level(a: Double, before: String) = DesignRules.garment(a, 0.35, 0.65, None, Some(before)).level
    assert(level(0.34, "blue_purple") == "blue_purple" && level(0.36, "soft_blue") == "soft_blue")
    assert(level(0.30, "blue_purple") == "soft_blue" && level(0.40, "soft_blue") == "blue_purple")
    assert(level(0.95, "soft_blue") == "bright_purple")
  }

  test("activation is zero at rest and grows with the signals") {
    val b = Baseline(70, 55, 3)
    assert(DesignRules.activation(70, 55, 3, 0.1, b) == 0.0)
    assert(DesignRules.activation(110, 25, 9, 0.1, b) == 1.0)
  }

  test("interior boosts ventilation above the CO2 limit") {
    assert(DesignRules.interior(0.2, 0.5, 400, 1100, 22, 1000).ventilation == "boost")
    assert(DesignRules.interior(1.0, 2.0, 400, 700, 22, 1000).atmosphere == "luminous_surge")
  }
}
