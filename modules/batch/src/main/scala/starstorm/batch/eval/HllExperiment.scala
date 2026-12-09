package starstorm.batch.eval

import java.time.Instant

import scala.collection.mutable

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{col, countDistinct, lit, window}

import starstorm.common.model.Structure
import starstorm.streaming.windows.WindowCounts

/** STA-15 (FR-003, SC-003): distinct active users per 5-minute window, Q1's HyperLogLog++
  * ([[WindowCounts.usersApprox]], Spark's `approx_count_distinct`) against the exact `countDistinct`.
  * Both count the cleaned day's events in Q1's 5-minute tumbling windows.
  *
  * Memory, per window on both sides: one HLL++ buffer (approximate) against the set of distinct logins of the
  * busiest window (exact), the set a non-approximate count has to hold. The HLL++ buffer size is a formula
  * from Spark's code ([[bufferBytes]]); the set is measured with [[Memory.estimate]].
  */
object HllExperiment extends Experiment {

  /** Distinct users per window, by window start. */
  type Answer = Map[Instant, Long]

  val structure: String = Structure.Hll

  /** Spark's relative standard deviation: 1%, 2% (Q1's setting) and 5% (ERD §7). */
  val settings: Seq[Map[String, Double]] = Seq(0.01, 0.02, 0.05).map(rsd => Map("rsd" -> rsd))

  def exact(ctx: EvalContext): Measured[Answer] = {
    val counts = perWindow(ctx, countDistinct(col("actor")))
    Measured(counts, busiestWindowLogins(ctx, counts))
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer] = {
    val rsd = params("rsd")
    Measured(perWindow(ctx, WindowCounts.usersApprox(rsd)), bufferBytes(rsd))
  }

  /** Mean relative error over the windows; also p50, p95, max and "n" (windows), and "within2pct", the
    * share of windows within 2% of exact (SC-003).
    */
  def score(approx: Answer, exact: Answer): Score = {
    val errors = exact.toSeq.collect {
      case (w, n) if n > 0 => Errors.relativeError(approx.getOrElse(w, 0L).toDouble, n.toDouble)
    }
    val base = Score.ofMean(errors)
    base.copy(extraMetrics = base.extraMetrics + ("within2pct" -> errors.count(_ <= 0.02).toDouble / errors.size))
  }

  /** Bytes of one Spark HLL++ buffer for `rsd` (Spark's `HyperLogLogPlusPlusHelper`): 2^p registers of 6
    * bits, 10 to a 64-bit word, with p = ⌈2·log2(1.106 / rsd)⌉. rsd 0.01 → p 14, 13,112 B; 0.02 → p 12,
    * 3,280 B; 0.05 → p 9, 416 B.
    */
  def bufferBytes(rsd: Double): Long = {
    val p = math.ceil(2.0 * math.log(1.106 / rsd) / math.log(2.0)).toInt
    ((1L << p) / 10 + 1) * 8
  }

  /** The window's distinct users, computed with `distinctUsers` over Q1's tumbling windows. */
  private def perWindow(ctx: EvalContext, distinctUsers: Column): Map[Instant, Long] = {
    import ctx.spark.implicits._
    ctx.events
      .groupBy(window(col("createdAt"), s"${ctx.config.streaming.windowMinutes} minutes"))
      .agg(distinctUsers.cast("long").as("users"))
      .select(col("window.start"), col("users"))
      .as[(Instant, Long)]
      .collect()
      .toMap
  }

  /** Bytes of the set of logins of the busiest window: what an exact count of that window holds. */
  private def busiestWindowLogins(ctx: EvalContext, counts: Map[Instant, Long]): Long = {
    import ctx.spark.implicits._
    val (busiest, _) = counts.maxBy(_._2)
    val until        = busiest.plusSeconds(ctx.config.streaming.windowMinutes * 60L)
    val logins = ctx.events
      .where(col("createdAt") >= lit(busiest) && col("createdAt") < lit(until))
      .select("actor")
      .distinct()
      .as[String]
      .collect()
    Memory.estimate(mutable.HashSet(logins: _*))
  }
}
