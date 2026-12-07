package starstorm.batch.baselines

import java.time.Instant

import org.apache.spark.sql.Dataset
import org.apache.spark.sql.functions.{col, lit, sum}

import starstorm.common.model.{BaselineDoc, EventType, GhEvent, RepoWindow}
import starstorm.streaming.windows.{EventStream, WindowCounts}

/** F7 baselines (ERD §6.1, FR-006): each repo's normal attention per 5-minute window over the baseline
  * days, as plain DataFrame functions so tests run them on small static Datasets.
  *
  * Attention is counted by Q1's own code ([[EventStream.clean]], [[WindowCounts.repoWindows]]) on a static
  * Dataset instead of a stream, so a baseline and the window it is compared with in Q2 follow exactly the
  * same rules: no bots, each event id once, stars and forks as distinct users, attention = stars + 2 × forks.
  */
object Baselines {

  /** The baseline documents for `events` (raw, uncleaned) over `days`.
    *
    * @param windowMinutes window length, `starstorm.streaming.windowMinutes` (the same as Q1's)
    * @param windows       number of windows the days hold (576 for 2 full days of 5-minute windows);
    *                      windows without stars or forks count as 0 in the mean and standard deviation
    * @param computedAt    stored in every document
    */
  def compute(
      events: Dataset[GhEvent],
      days: BaselineDays,
      windowMinutes: Int,
      windows: Long,
      computedAt: Instant
  ): Dataset[BaselineDoc] =
    fromRepoWindows(repoWindows(events, days, windowMinutes), windows, days.labels, computedAt)

  /** Each repo's attention in each window of the baseline days, only where it is above 0. Only stars and
    * forks can add attention, so other event types are dropped before counting; that changes no count.
    */
  def repoWindows(events: Dataset[GhEvent], days: BaselineDays, windowMinutes: Int): Dataset[RepoWindow] = {
    val starsAndForks = events.where(
      col("eventType").isin(EventType.Watch, EventType.Fork) &&
        col("createdAt") >= lit(days.from) &&
        col("createdAt") < lit(days.until)
    )
    // On a static Dataset there is no watermark: clean drops every repeated event id.
    WindowCounts
      .repoWindows(EventStream.clean(starsAndForks, watermarkMinutes = 0), windowMinutes)
      .where(col("attention") > 0)
  }

  /** One [[BaselineDoc]] per repo with attention in at least one window. A repo with none gets no
    * document, which Q2 reads as "no baseline" (contracts.md).
    */
  def fromRepoWindows(rows: Dataset[RepoWindow], windows: Long, days: Seq[String], computedAt: Instant): Dataset[BaselineDoc] = {
    import rows.sparkSession.implicits._
    rows
      .groupBy("repo")
      .agg(sum("attention").as("total"), sum(col("attention") * col("attention")).as("totalOfSquares"))
      .as[(String, Long, Long)]
      .map { case (repo, total, totalOfSquares) =>
        val (mean, stddev) = meanAndStddev(total, totalOfSquares, windows)
        BaselineDoc(_id = repo, meanAttention = mean, stddevAttention = stddev, windows = windows, days = days, computedAt = computedAt)
      }
  }

  /** Mean and population standard deviation of `windows` values whose sum is `total` and sum of squares is
    * `totalOfSquares`; windows with no row are the zeros. Population, not sample: the windows are every
    * window of the baseline days, not a sample of them.
    *
    * The variance is (n·Σx² − (Σx)²) / n². Attention is a whole number, so the numerator is computed exactly
    * in Long and can't come out slightly negative from rounding; only the last division is in Double.
    */
  def meanAndStddev(total: Long, totalOfSquares: Long, windows: Long): (Double, Double) = {
    require(windows > 0, s"windows must be positive, was $windows")
    val numerator = Math.subtractExact(Math.multiplyExact(windows, totalOfSquares), Math.multiplyExact(total, total))
    val n         = windows.toDouble
    (total / n, math.sqrt(numerator.toDouble) / n)
  }
}
