package starstorm.batch.eval

import scala.collection.mutable

import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.functions.{col, floor}
import org.apache.spark.util.sketch.CountMinSketch

import starstorm.common.model.{EventType, GhEvent, Structure}
import starstorm.streaming.alerts.{Episodes, StarFarm}

/** Accuracy of the star-farm Count-Min Sketch (F11, STA-19; ERD §7): stars per account in the last hour,
  * counted the way Q2 counts them ([[StarFarm]]: one sketch per 5-minute window, an hour = the sum of 12
  * windows), against an exact group-by.
  *
  * The answer is each account's peak stars in an hour: the most stars it gave in the hour ending at the
  * end of any window in which it starred. That is the number Q2 compares with `starFarm.minStarsPerHour`
  * (an account is a star farm when it reaches it). `count_error` is its relative error, mean over accounts.
  * Extra metrics: how many accounts the sketch puts on the wrong side of the star-farm line
  * (`misclassified`), split into `false_farms` and `missed_farms` (always 0: a Count-Min estimate is never
  * below the true count), and `exact_farms`, the true number of star-farm accounts.
  *
  * A star is one (repo, account, window), as in Q2. Both sides start from the same Spark job over the
  * day's stars, so the timing compares the counting itself.
  *
  * Memory, both sides for the busiest hour (the 12 windows Q2 holds to classify an account): 12 sketches
  * against 12 exact hash maps of account → stars.
  */
object StarFarmExperiment extends Experiment {

  /** Peak stars in an hour, per account that starred at least once. */
  type Answer = Map[String, Long]

  val structure: String = Structure.CmsStarFarm

  /** The star-farm line used to count misclassified accounts: `starstorm.starFarm.minStarsPerHour` (50). */
  val MinStarsPerHour: Long = Episodes.DefaultStarFarm.minStarsPerHour.toLong

  /** Widths 500, 2,719 (ε = 0.001, ERD §7) and 5,000, all with depth 5 (δ = 0.01). */
  val settings: Seq[Map[String, Double]] =
    Seq(500, StarFarm.Width, 5000).map(w => Map("width" -> w.toDouble, "depth" -> StarFarm.Depth.toDouble))

  def exact(ctx: EvalContext): Measured[Answer] = {
    import ctx.spark.implicits._
    val windowMs = windowMsOf(ctx)
    val counts   = stars(ctx).groupBy("actor", "window").count().as[(String, Long, Long)].collect()
    val perActor = mutable.Map.empty[String, mutable.Map[Long, Long]]
    counts.foreach { case (actor, w, n) => perActor.getOrElseUpdate(actor, mutable.Map.empty)(w) = n }
    val answer = perActor.map { case (actor, byWindow) =>
      actor -> byWindow.keys.map(w => hour(w, windowMs)(byWindow.getOrElse(_, 0L))).max
    }.toMap
    Measured(answer, {
      val busiest = busiestHour(counts.map { case (_, w, n) => (w, n) }, windowMs)
      val maps = busiest.map { w =>
        val m = mutable.HashMap.empty[String, Long]
        counts.foreach { case (actor, cw, n) => if (cw == w) m(actor) = n }
        m
      }
      Memory.estimate(maps)
    })
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Answer] = {
    import ctx.spark.implicits._
    val windowMs = windowMsOf(ctx)
    val (width, depth) = (params("width").toInt, params("depth").toInt)
    val rows     = stars(ctx).select("actor", "window").as[(String, Long)].collect()
    val sketches = mutable.Map.empty[Long, CountMinSketch]
    rows.foreach { case (actor, w) => sketches.getOrElseUpdate(w, StarFarm.newSketch(width, depth)).add(actor) }
    val answer = rows.groupBy(_._1).map { case (actor, own) =>
      actor -> own.map(_._2).distinct.map(w => hour(w, windowMs)(k => sketches.get(k).fold(0L)(_.estimateCount(actor)))).max
    }
    Measured(answer, {
      val perWindow = rows.groupBy(_._2).map { case (w, r) => (w, r.length.toLong) }.toSeq
      Memory.estimate(busiestHour(perWindow, windowMs).flatMap(sketches.get))
    })
  }

  def score(approx: Answer, exact: Answer): Score = {
    val base        = Score.ofMean(exact.toSeq.map { case (actor, n) => Errors.relativeError(approx.getOrElse(actor, 0L).toDouble, n.toDouble) })
    val farm        = (counts: Answer, actor: String) => counts.getOrElse(actor, 0L) >= MinStarsPerHour
    val falseFarms  = exact.keys.count(a => farm(approx, a) && !farm(exact, a))
    val missedFarms = exact.keys.count(a => !farm(approx, a) && farm(exact, a))
    base.copy(
      extraMetrics = base.extraMetrics ++ Map(
        "misclassified" -> (falseFarms + missedFarms).toDouble,
        "false_farms"   -> falseFarms.toDouble,
        "missed_farms"  -> missedFarms.toDouble,
        "exact_farms"   -> exact.keys.count(farm(exact, _)).toDouble
      )
    )
  }

  /** The day's stars, one row per (repo, account, window): columns actor, window (start, epoch ms). */
  private def stars(ctx: EvalContext): DataFrame = {
    val windowSec = windowMsOf(ctx) / 1000
    starsOf(ctx.events, windowSec)
  }

  /** Separate from [[stars]] so the Spark task captures only `windowSec`, not the context. */
  private def starsOf(events: Dataset[GhEvent], windowSec: Long): DataFrame =
    events
      .where(col("eventType") === EventType.Watch)
      .select(col("repo"), col("actor"), (floor(col("createdAt").cast("long") / windowSec) * windowSec * 1000).as("window"))
      .distinct()

  private def windowMsOf(ctx: EvalContext): Long = ctx.config.streaming.windowMinutes * 60000L

  /** Sum of `count` over the hour ending at the end of the window starting at `w` (12 windows). */
  private def hour(w: Long, windowMs: Long)(count: Long => Long): Long =
    (0 until (3600000L / windowMs).toInt).map(k => count(w - k * windowMs)).sum

  /** The windows of the hour with the most stars, as window starts. */
  private def busiestHour(starsPerWindow: Seq[(Long, Long)], windowMs: Long): Seq[Long] = {
    val total = starsPerWindow.groupBy(_._1).map { case (w, xs) => w -> xs.map(_._2).sum }
    val end   = total.keys.maxBy(w => hour(w, windowMs)(total.getOrElse(_, 0L)))
    (0 until (3600000L / windowMs).toInt).map(k => end - k * windowMs)
  }
}
