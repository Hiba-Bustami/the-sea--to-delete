package seawithin

/** STEP 3, the size of the sketch. Turns the error we accept into the size of the Count-Min Sketch.
  *
  * With N events in a window, an estimate is never too low, and it is too high by
  * more than epsilon * N with probability at most delta.
  *   width = ceil(e / epsilon)       columns: more columns, fewer collisions
  *   depth = ceil(ln(1 / delta))     rows: more rows, less chance that all collide
  */
case class SketchParams(epsilon: Double, delta: Double) {
  val width: Int = math.ceil(math.E / epsilon).toInt
  val depth: Int = math.ceil(math.log(1.0 / delta)).toInt
  /** Each counter is an 8-byte Long. */
  val bytes: Long = width.toLong * depth * 8L
}
