package starstorm.batch.eval

import starstorm.common.model.{ErrorMetric, Structure}

/** One probabilistic structure's accuracy experiment (F8, FR-010, ERD §7). Each structure's owner writes
  * one, in this folder, and adds it to [[Experiments.All]]; [[EvalRunner]] does the rest: it runs the exact
  * side once and the approximate side once per setting, times both, scores the error and writes one
  * `eval_runs` document per setting.
  *
  * {{{
  *   object HllExperiment extends Experiment {
  *     type Answer = Map[Instant, Long]                       // distinct users per window
  *     val structure = Structure.Hll
  *     val settings  = Seq(Map("rsd" -> 0.01), Map("rsd" -> 0.02), Map("rsd" -> 0.05))
  *
  *     def exact(ctx: EvalContext)  = Measured(answer = ..., memoryBytes = ...)
  *     def approx(ctx: EvalContext, params: Map[String, Double]) = Measured(answer = ..., memoryBytes = ...)
  *     def score(approx: Answer, exact: Answer) =
  *       Score.ofMean(exact.toSeq.map { case (w, n) => Errors.relativeError(approx.getOrElse(w, 0L).toDouble, n.toDouble) })
  *   }
  * }}}
  * A complete one that runs: `ExampleExperiment` in the tests.
  *
  * Rules, so the numbers of all five structures mean the same thing:
  *  - '''Start from [[EvalContext.events]]''' (the processed day, cleaned like Q1) or read what you need
  *    yourself (LSH: embeddings from MongoDB). Reading the day's files is not counted in either side's time.
  *  - '''Return a finished answer''': plain Scala values collected to the driver, never a `Dataset`. The time
  *    is measured around [[exact]] and [[approx]], so all the work has to happen inside them.
  *  - '''Same answer type for both sides''', so [[score]] can compare them.
  *  - '''Memory is the bytes the structure needs to give its answer''': the sketch, filter or index for
  *    the approximate side, the exact counter, set or vector table for the exact side. Use
  *    [[Memory.estimate]] on a driver-side object, or a formula from the structure's size (say which in a
  *    comment). Count the same thing on both sides, e.g. both per window or both for the whole day. It is
  *    measured after the clock stops (see [[Measured]]).
  *  - '''Error''': use [[Errors]] and [[Score.ofMean]], so all experiments compute it the same way.
  *  - Code that runs inside Spark tasks must not capture the [[EvalContext]] (it isn't serializable).
  */
trait Experiment {

  /** What one computation gives, e.g. `Map[Instant, Long]` for distinct users per window, `Seq[String]` for
    * a top 10, `Map[String, Boolean]` for "already enriched?" answers.
    */
  type Answer

  /** One of [[Structure]]: "hll", "cms_top10", "cms_star_farm", "bloom", "lsh". */
  def structure: String

  /** The parameter settings to compare, e.g. `Map("epsilon" -> 0.001, "delta" -> 0.01)`. At least 3
    * (FR-010); each becomes one `eval_runs` document.
    */
  def settings: Seq[Map[String, Double]]

  /** Work both sides start from but that belongs to neither, e.g. collecting the keys a filter is built from.
    * [[EvalRunner]] calls it once, before [[exact]], and doesn't time it (like reading the day's files).
    * Keep the result with [[EvalContext.memo]] and read it there in [[exact]] and [[approx]]. Default:
    * nothing; most experiments time their Spark job on both sides instead.
    */
  def prepare(ctx: EvalContext): Unit = ()

  /** The exact answer and the memory it needs. Run once per experiment; every setting is compared with it. */
  def exact(ctx: EvalContext): Measured[Answer]

  /** The approximate answer at one setting and the memory its structure needs. */
  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer]

  /** The error of `approx` against `exact`, in this structure's [[metric]]. */
  def score(approx: Answer, exact: Answer): Score

  /** The error measure, fixed per structure (contracts.md). */
  final def metric: String = Experiment.metricOf(structure)
}

object Experiment {

  /** Each structure's error measure (ERD §7, contracts.md `eval_runs`). */
  val MetricOf: Map[String, String] = Map(
    Structure.Hll         -> ErrorMetric.RelativeError,
    Structure.CmsTop10    -> ErrorMetric.Top10Overlap,
    Structure.CmsStarFarm -> ErrorMetric.CountError,
    Structure.Bloom       -> ErrorMetric.FalsePositiveRate,
    Structure.Lsh         -> ErrorMetric.RecallAt10
  )

  /** Metrics where a higher value is better (the overlap and the recall); for the others lower is better. */
  val HigherIsBetter: Set[String] = Set(ErrorMetric.Top10Overlap, ErrorMetric.RecallAt10)

  /** The FR-010 minimum number of settings per structure. */
  val MinSettings = 3

  def metricOf(structure: String): String =
    MetricOf.getOrElse(
      structure,
      throw new IllegalArgumentException(s"Unknown structure '$structure'; expected one of ${Structure.All.toSeq.sorted.mkString(", ")}")
    )

  /** Problems that stop an experiment before it runs: an unknown structure, no settings, a repeated or empty
    * setting, a parameter value that isn't a finite number.
    */
  def problems(e: Experiment): Seq[String] = {
    val structure = Option(e.structure).getOrElse("")
    val settings  = Option(e.settings).getOrElse(Seq.empty)
    Seq(
      (!MetricOf.contains(structure)) -> s"unknown structure '$structure'; expected one of ${Structure.All.toSeq.sorted.mkString(", ")}",
      settings.isEmpty                -> "no settings",
      settings.exists(_.isEmpty)      -> "a setting with no parameters",
      (settings.distinct.size != settings.size) -> "the same setting twice",
      settings.exists(_.exists { case (k, v) => k.trim.isEmpty || v.isNaN || v.isInfinite }) ->
        "a parameter with an empty name or a value that isn't a finite number"
    ).collect { case (true, problem) => problem }
  }
}

/** One side's answer and the memory it needs, in bytes.
  *
  * The memory is worked out only after the runner has stopped the clock, so measuring it (walking a large
  * set with [[Memory.estimate]], or collecting something to measure) never counts as time:
  * `Measured(answer, Memory.estimate(sketch))` runs the estimate later.
  */
final class Measured[A](val answer: A, memory: => Long) {
  lazy val memoryBytes: Long = memory
}

object Measured {
  def apply[A](answer: A, memoryBytes: => Long): Measured[A] = new Measured(answer, memoryBytes)
}

/** An experiment's error at one setting: the main value, stored as `error`, and other values worth
  * keeping, stored as `extraMetrics` (e.g. "p95", "max", "n").
  */
final case class Score(error: Double, extraMetrics: Map[String, Double] = Map.empty)

object Score {

  /** The usual summary when there is one error value per item (window, account, query): `error` is the
    * mean; `extraMetrics` holds "p50", "p95" and "max" (nearest rank) and "n", the number of items.
    */
  def ofMean(values: Seq[Double]): Score = {
    require(values.nonEmpty, "no values to score")
    require(values.forall(v => !v.isNaN), "a NaN error value")
    val sorted = values.sorted.toIndexedSeq
    Score(
      error = values.sum / values.size,
      extraMetrics = Map(
        "p50" -> Errors.percentile(sorted, 0.50),
        "p95" -> Errors.percentile(sorted, 0.95),
        "max" -> sorted.last,
        "n"   -> values.size.toDouble
      )
    )
  }
}
