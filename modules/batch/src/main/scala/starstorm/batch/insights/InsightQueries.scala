package starstorm.batch.insights

import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDate, ZoneOffset}

import org.apache.spark.sql.{DataFrame, Encoder, SparkSession}

import starstorm.common.model.{AlertStatus, CategoryCountRow, PeakHourRow, TrendDurationRow, TrendingLeadRow}

/** One UTC day, `from` included and `to` (the start of the next day) not: the time range of every insight. */
final case class DayRange(from: Instant, to: Instant) {

  /** End of the day after: the Trending page is compared over the day and the next one (SC-005: 12–13 March). */
  def nextDayEnd: Instant = to.plus(1, ChronoUnit.DAYS)
}

object DayRange {
  def of(day: LocalDate): DayRange =
    DayRange(day.atStartOfDay(ZoneOffset.UTC).toInstant, day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant)
}

/** The four day insights (F7, US7, FR-009) as Spark SQL over temporary views, so the job runs them on MongoDB and
  * the tests on a few rows. Values are passed as named parameters (`:from`), never pasted into the text.
  *
  * | View                 | Columns used                                                          | From          |
  * |----------------------|-----------------------------------------------------------------------|---------------|
  * | `windows`            | `windowStart`, `eventsByType`                                         | `windows`     |
  * | `repo_windows`       | `repo`, `windowStart`, `attention`                                    | `repo_windows`|
  * | `alerts`             | `_id`, `repo`, `status`, `start`, `end`, `durationMinutes`, `category`| `alerts`      |
  * | `trending_snapshots` | `at`, `repos`                                                         | [[TrendingPages]] |
  */
object InsightQueries {

  object Views {
    val Windows           = "windows"
    val RepoWindows       = "repo_windows"
    val Alerts            = "alerts"
    val TrendingSnapshots = "trending_snapshots"
  }

  /** Events per hour of the day and event type, with how many 5-minute windows the hour has (12 when complete).
    * `windows` holds non-bot events, each id once (Q1). A document without `eventsByType` is a window whose totals
    * are not written yet (Q1 writes its distinct users separately), so it isn't counted as stored.
    */
  val PeakHoursSql: String =
    """WITH day_windows AS (
      |  SELECT hour(windowStart) AS hour, eventsByType
      |  FROM windows
      |  WHERE windowStart >= :from AND windowStart < :to AND eventsByType IS NOT NULL
      |),
      |hours AS (
      |  SELECT hour, CAST(count(*) AS INT) AS windows
      |  FROM day_windows
      |  GROUP BY hour
      |),
      |events AS (
      |  SELECT hour, eventType, sum(n) AS events
      |  FROM day_windows LATERAL VIEW explode(eventsByType) types AS eventType, n
      |  GROUP BY hour, eventType
      |)
      |SELECT events.hour, events.eventType, events.events, hours.windows
      |FROM events JOIN hours ON events.hour = hours.hour
      |ORDER BY events.hour, events.events DESC, events.eventType""".stripMargin

  /** How long each trend lasted: one row per alert that started that day and has closed. A trend ends when its
    * alert closes (decision of 1 Dec), so `end` and `durationMinutes` are Q2's.
    */
  val TrendDurationSql: String =
    """SELECT repo, _id AS alertId, start, `end`, durationMinutes
      |FROM alerts
      |WHERE status = :closed AND start >= :from AND start < :to
      |ORDER BY durationMinutes DESC, start, repo""".stripMargin

  /** Alerts of that day not closed yet; [[TrendDurationSql]] leaves them out. */
  val ActiveAlertsSql: String =
    """SELECT count(*) FROM alerts
      |WHERE status <> :closed AND start >= :from AND start < :to""".stripMargin

  /** Alerts per LLM category; those without an answer are counted as `unexplained`, not dropped. */
  val TopCategoriesSql: String =
    """SELECT category, count(*) AS alerts
      |FROM (
      |  SELECT coalesce(category, :unexplained) AS category
      |  FROM alerts
      |  WHERE start >= :from AND start < :to
      |)
      |GROUP BY category
      |ORDER BY alerts DESC, category""".stripMargin

  /** Every repo on GitHub's Trending page that day or the next, with its first alert of the day if it has one.
    * Names are compared in lower case, as GitHub does. Alerted repos first, then in the order they were listed.
    */
  val TrendingLeadSql: String =
    """WITH listed AS (
      |  SELECT lower(repo) AS name, min_by(repo, at) AS repo, min(at) AS firstTrendingAt
      |  FROM trending_snapshots LATERAL VIEW explode(repos) page AS repo
      |  WHERE at < :nextDayEnd
      |  GROUP BY lower(repo)
      |  HAVING max(at) >= :from
      |),
      |first_alert AS (
      |  SELECT lower(repo) AS name, min_by(_id, start) AS alertId, min(start) AS alertStart
      |  FROM alerts
      |  WHERE start >= :from AND start < :to
      |  GROUP BY lower(repo)
      |),
      |peak AS (
      |  SELECT lower(repo) AS name, max(attention) AS peakAttention
      |  FROM repo_windows
      |  WHERE windowStart >= :from AND windowStart < :to
      |  GROUP BY lower(repo)
      |)
      |SELECT
      |  listed.repo,
      |  listed.firstTrendingAt,
      |  listed.firstTrendingAt < :from AS alreadyTrending,
      |  coalesce(peak.peakAttention, 0) AS peakAttention,
      |  first_alert.alertId,
      |  first_alert.alertStart,
      |  CASE WHEN listed.firstTrendingAt >= :from
      |    THEN (unix_seconds(listed.firstTrendingAt) - unix_seconds(first_alert.alertStart)) / 3600
      |  END AS hoursEarlier
      |FROM listed
      |LEFT JOIN first_alert ON listed.name = first_alert.name
      |LEFT JOIN peak ON listed.name = peak.name
      |ORDER BY first_alert.alertId IS NULL, listed.firstTrendingAt, listed.repo""".stripMargin

  def peakHours(spark: SparkSession, day: DayRange): Seq[PeakHourRow] = {
    import spark.implicits._
    rows[PeakHourRow](spark, PeakHoursSql, range(day))
  }

  def trendDurations(spark: SparkSession, day: DayRange): Seq[TrendDurationRow] = {
    import spark.implicits._
    rows[TrendDurationRow](spark, TrendDurationSql, range(day) + ("closed" -> AlertStatus.Closed))
  }

  def activeAlerts(spark: SparkSession, day: DayRange): Long =
    spark.sql(ActiveAlertsSql, range(day) + ("closed" -> AlertStatus.Closed)).head().getLong(0)

  def topCategories(spark: SparkSession, day: DayRange): Seq[CategoryCountRow] = {
    import spark.implicits._
    rows[CategoryCountRow](spark, TopCategoriesSql, range(day) + ("unexplained" -> CategoryCountRow.Unexplained))
  }

  def trendingLead(spark: SparkSession, day: DayRange): Seq[TrendingLeadRow] = {
    import spark.implicits._
    rows[TrendingLeadRow](spark, TrendingLeadSql, range(day) + ("nextDayEnd" -> day.nextDayEnd))
  }

  private def range(day: DayRange): Map[String, Any] = Map("from" -> day.from, "to" -> day.to)

  /** The result in the query's order. Results are small (at most a few hundred rows), so they fit on the driver. */
  private def rows[R: Encoder](spark: SparkSession, sql: String, args: Map[String, Any]): Seq[R] = {
    val result: DataFrame = spark.sql(sql, args)
    result.as[R].collect().toSeq
  }
}
