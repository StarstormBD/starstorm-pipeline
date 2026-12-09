package starstorm.batch.eval

import java.time.Instant

import scala.collection.mutable

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.{approx_count_distinct, col, countDistinct, lit, window}

import starstorm.common.model.Structure

/** A complete [[Experiment]] to copy from: distinct users per window with Spark's built-in HyperLogLog++
  * (`approx_count_distinct`) against the exact `countDistinct`. It is an example for the experiment
  * owners and the end-to-end check of the runner ([[EvalRunnerCheck]]), not the HLL experiment of STA-15,
  * so it is not in [[Experiments.All]].
  *
  * Memory, per window on both sides: one HLL++ buffer (approximate) against the set of distinct logins of
  * the busiest window (exact), the set a non-approximate count has to hold.
  */
object ExampleExperiment extends Experiment {

  /** Distinct users per window, by window start. */
  type Answer = Map[Instant, Long]

  val structure: String = Structure.Hll

  /** Spark's relative standard deviation: 1%, 2% and 5%. */
  val settings: Seq[Map[String, Double]] = Seq(Map("rsd" -> 0.01), Map("rsd" -> 0.02), Map("rsd" -> 0.05))

  def exact(ctx: EvalContext): Measured[Answer] = {
    val counts = perWindow(ctx, countDistinct(col("actor")))
    Measured(counts, {
      // measured after the clock stops: collect the busiest window's logins into the set an exact count holds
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
    })
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer] = {
    val rsd = params("rsd")
    Measured(perWindow(ctx, approx_count_distinct(col("actor"), rsd)), hllBufferBytes(rsd))
  }

  /** Mean relative error over the windows (and p50, p95, max). */
  def score(approx: Answer, exact: Answer): Score =
    Score.ofMean(exact.toSeq.map { case (w, n) => Errors.relativeError(approx.getOrElse(w, 0L).toDouble, n.toDouble) })

  /** Bytes of one Spark HLL++ buffer for `rsd` (Spark's HyperLogLogPlusPlusHelper): 2^p registers of 6 bits,
    * 10 to a 64-bit word, with p = ⌈2·log2(1.106 / rsd)⌉.
    */
  def hllBufferBytes(rsd: Double): Long = {
    val p = math.ceil(2.0 * math.log(1.106 / rsd) / math.log(2.0)).toInt
    ((1L << p) / 10 + 1) * 8
  }

  private def perWindow(ctx: EvalContext, distinctUsers: Column): Map[Instant, Long] = {
    import ctx.spark.implicits._
    ctx.events
      .groupBy(window(col("createdAt"), s"${ctx.config.streaming.windowMinutes} minutes").getField("start").as("start"))
      .agg(distinctUsers.as("users"))
      .as[(Instant, Long)]
      .collect()
      .toMap
  }
}

/** Runs the real job (12 March, MongoDB from the config) with only [[ExampleExperiment]], to check the
  * runner end to end. Point it at a scratch database:
  * {{{
  *   MONGO_DATABASE=starstorm_evalcheck sbt "batch/Test/runMain starstorm.batch.eval.EvalRunnerCheck"
  *   MONGO_DATABASE=starstorm_evalcheck sbt "batch/runMain starstorm.batch.eval.EvalCharts --out=<dir>"
  * }}}
  */
object EvalRunnerCheck {
  def main(args: Array[String]): Unit = EvalRunner.runJob(args, Seq(ExampleExperiment))
}
