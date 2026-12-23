package seawithin

/** Resting values of one wearer, stored in the `devices` collection. */
case class Baseline(hr: Double, hrv: Double, eda: Double)

case class GarmentCommand(
    level: String, color: String, led_brightness: Int, pattern: String, reason: String)

case class InteriorCommand(
    atmosphere: String, light_color: String, light_brightness: Int, ventilation: String,
    art_scene: String, art_speed: Double, energy: Double, reason: String)

/** STEP 3, the decisions. Rules that turn analytics into physical responses. Pure functions: no Spark, no database. */
object DesignRules {
  /** Limits x to the range from lo to hi. */
  def clamp(x: Double, lo: Double = 0.0, hi: Double = 1.0): Double = math.max(lo, math.min(hi, x))

  /** Physiological activation from 0 (at rest) to 1 (strongly activated).
    *
    * Each signal is measured against the wearer's own baseline. Movement lowers the result,
    * because walking raises the heart rate too. This describes a physical change. It does not
    * say which emotion, if any, caused it. The weights are design choices, not clinical ones.
    */
  def activation(hr: Double, hrv: Double, eda: Double, movement: Double, b: Baseline): Double = {
    val heart = clamp((hr - b.hr) / 40.0)
    val variability = clamp((b.hrv - hrv) / 30.0)
    val skin = clamp((eda - b.eda) / 6.0)
    clamp(0.40 * heart + 0.25 * variability + 0.35 * skin - 0.10 * clamp(movement - 0.3))
  }

  val GarmentLevels: Seq[String] = Seq("soft_blue", "blue_purple", "bright_purple")
  val Atmospheres: Seq[String] = Seq("calm_tide", "flowing_current", "luminous_surge")

  /** Picks one of three levels. A value within `Margin` of a threshold keeps the previous
    * level, so that lights do not flicker when a signal hovers around the threshold. */
  private val Margin = 0.03
  def level(value: Double, low: Double, high: Double, names: Seq[String], previous: Option[String]): String = {
    def index(v: Double) = if (v >= high) 2 else if (v >= low) 1 else 0
    val before = previous.map(names.indexOf(_)).filter(_ >= 0)
    val reachable = index(value - Margin) to index(value + Margin)
    names(before.filter(reachable.contains(_)).getOrElse(index(value)))
  }

  /** Level, colour, brightness and pattern for one garment. `forced` is a level set by hand. */
  def garment(activation: Double, low: Double, high: Double, forced: Option[String],
      previous: Option[String] = None): GarmentCommand = {
    val level = forced.getOrElse(this.level(activation, low, high, GarmentLevels, previous))
    val reason = forced match {
      case Some(_) => "Set by hand in the interface"
      case None    => f"Activation $activation%.2f with thresholds $low%.2f and $high%.2f"
    }
    level match {
      case "bright_purple" =>
        GarmentCommand(level, "#B04DFF", brightness(80, 100, activation), "pulse_bloom", reason)
      case "blue_purple" =>
        GarmentCommand(level, "#6E6BFF", brightness(50, 75, activation), "flow", reason)
      case _ =>
        GarmentCommand("soft_blue", "#5FA8FF", brightness(20, 45, activation), "slow_glow", reason)
    }
  }

  /** @param occupancyShare people in the zone divided by its capacity
    * @param fashionShare   the zone's fashion activity, where 1.0 means an average zone */
  def interior(
      occupancyShare: Double, fashionShare: Double, lux: Double, co2: Double,
      temperature: Double, co2Limit: Double, previous: Option[String] = None): InteriorCommand = {
    val energy = clamp(0.5 * clamp(occupancyShare) + 0.5 * clamp(fashionShare / 2.0))
    // In a bright room the lamps have to work harder for the colour to be visible.
    val lamps = math.round(30 + 40 * energy + 30 * clamp(lux / 1000.0)).toInt
    val ventilation = if (co2 >= co2Limit) "boost" else if (temperature > 25.0) "cool" else "normal"
    val reason = f"Energy $energy%.2f, CO2 $co2%.0f ppm with limit $co2Limit%.0f"
    val atmosphere = level(energy, 0.40, 0.65, Atmospheres, previous)
    val (color, scene, speed) = atmosphere match {
      case "luminous_surge"  => ("#A65BFF", "bioluminescent_bloom", 1.8)
      case "flowing_current" => ("#7577FF", "jellyfish_drift", 1.0)
      case _                 => ("#4FB3E8", "deep_blue_waves", 0.5)
    }
    InteriorCommand(atmosphere, color, lamps, ventilation, scene, speed, energy, reason)
  }

  private def brightness(lo: Int, hi: Int, activation: Double): Int =
    math.round(lo + (hi - lo) * clamp(activation)).toInt
}
