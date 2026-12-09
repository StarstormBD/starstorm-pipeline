package starstorm.batch.eval

import java.time.Instant

import scala.collection.mutable

import starstorm.common.model.{RepoScore, Structure}
import starstorm.streaming.windows.{Top10, WindowCounts}

/** STA-16 (FR-004, SC-002): the top 10 repos by attention per 5-minute window, Q1's Count-Min Sketch plus
  * top-k heap ([[Top10.approx]]) against the exact top 10 ([[Top10.exactWithTies]]), on Q1's own per-repo
  * attention ([[WindowCounts.repoWindows]]). Both sides compute that attention, then pick their top 10; so
  * the time difference is the sketch and heap against sorting every repo.
  *
  * Memory, per window on both sides: the sketch (width × depth 64-bit counters) plus the heap's 10 entries
  * (approximate) against a counter for every active repo of the busiest window (exact), both measured with
  * [[Memory.estimate]].
  *
  * Error: the top-10 overlap ([[Errors.topKOverlap]], 0 to 10) averaged over the windows that have active
  * repos. A repo tied with the exact 10th counts as a hit, since more than one top 10 is then correct.
  */
object CmsTop10Experiment extends Experiment {

  /** Per window start: the top 10 (approximate) or the top 10 plus repos tied with the 10th (exact). */
  type Answer = Map[Instant, Seq[RepoScore]]

  val structure: String = Structure.CmsTop10

  /** Widths 500, 2,719 (ε = 0.001, Q1's setting) and 5,000, each with depth 5 (δ = 0.01): ERD §7's range. */
  val settings: Seq[Map[String, Double]] = Seq(500.0, 2719.0, 5000.0).map(w => Map("width" -> w, "depth" -> 5.0))

  def exact(ctx: EvalContext): Measured[Answer] = {
    val tops = perWindow(ctx)(scores => Top10.exactWithTies(scores))
    Measured(tops, Memory.estimate(busiestWindowCounters(ctx)))
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer] = {
    val (width, depth) = (params("width").toInt, params("depth").toInt)
    val tops           = perWindow(ctx)(scores => Top10.approx(scores, width, depth))
    Measured(tops, {
      // the sketch after the busiest window, and the heap's 10 entries
      val sketch = Top10.sketch(width, depth)
      val top    = Top10.approxWithSketch(busiestWindowCounters(ctx).map { case (r, a) => RepoScore(r, a) }, sketch)
      Memory.estimate(sketch) + Memory.estimate(top)
    })
  }

  /** Mean overlap over the windows with active repos; also p50, p95, max, "n" (windows), "min", and
    * "atLeast9", the share of windows with an overlap of 9 or 10 (SC-002).
    */
  def score(approx: Answer, exact: Answer): Score = {
    val overlaps = exact.toSeq.collect {
      case (w, truth) if truth.nonEmpty =>
        val names = approx.getOrElse(w, Seq.empty).map(_.repo)
        Errors.topKOverlap(names, truth.map(s => s.repo -> s.attention).toMap, Top10.K).toDouble
    }
    val base = Score.ofMean(overlaps)
    base.copy(extraMetrics = base.extraMetrics ++ Map("min" -> overlaps.min, "atLeast9" -> overlaps.count(_ >= 9).toDouble / overlaps.size))
  }

  /** Q1's per-repo attention for every window, then `pick` on each window's (repo, attention) list, on the
    * executors. `pick` must not capture the [[EvalContext]].
    */
  private def perWindow(ctx: EvalContext)(pick: Vector[RepoScore] => Seq[RepoScore]): Map[Instant, Seq[RepoScore]] = {
    import ctx.spark.implicits._
    WindowCounts
      .repoWindows(ctx.events, ctx.config.streaming.windowMinutes)
      .groupByKey(_.windowStart)
      .mapGroups((start, rows) => start -> pick(rows.map(r => RepoScore(r.repo, r.attention)).toVector))
      .collect()
      .toMap
  }

  /** The busiest window's counter per active repo: what an exact top 10 of that window holds. */
  private def busiestWindowCounters(ctx: EvalContext): mutable.HashMap[String, Long] = {
    import ctx.spark.implicits._
    val rows = WindowCounts.repoWindows(ctx.events, ctx.config.streaming.windowMinutes).where($"attention" > 0).persist()
    try {
      val busiest = rows.groupBy("windowStart").count().orderBy($"count".desc).select("windowStart").as[Instant].head()
      val pairs   = rows.where($"windowStart" === busiest).select("repo", "attention").as[(String, Long)].collect()
      mutable.HashMap(pairs: _*)
    } finally rows.unpersist()
  }
}
