package starstorm.batch.insights

import java.time.{Instant, LocalDate}

import starstorm.batch.baselines.SparkSuite
import starstorm.common.model._

import InsightQueries.Views

/** The columns of `alerts` the queries use, with the explainer's category still missing on some. */
final case class TestAlert(
    _id: String,
    repo: String,
    status: String,
    start: Instant,
    end: Option[Instant],
    durationMinutes: Long,
    category: Option[String]
)

object TestAlert {
  def closed(repo: String, start: String, minutes: Long, category: Option[String] = None): TestAlert = {
    val s = Instant.parse(start)
    TestAlert(s"$repo|$start", repo, AlertStatus.Closed, s, Some(s.plusSeconds(minutes * 60)), minutes, category)
  }
  def active(repo: String, start: String, minutes: Long, category: Option[String] = None): TestAlert =
    closed(repo, start, minutes, category).copy(status = AlertStatus.Active, end = None)
}

/** The four insight queries (STA-14, US7) on a few rows whose answers are known. */
class InsightQueriesSpec extends SparkSuite {

  private val date = LocalDate.parse("2025-03-12")
  private val day  = DayRange.of(date)

  private def at(time: String): Instant = Instant.parse(s"2025-03-12T$time:00Z")

  private def windows(rows: (Instant, Option[Map[String, Long]])*): Unit = {
    import spark.implicits._
    rows.toDF("windowStart", "eventsByType").createOrReplaceTempView(Views.Windows)
  }

  private def alerts(rows: TestAlert*): Unit = {
    import spark.implicits._
    rows.toDF().createOrReplaceTempView(Views.Alerts)
  }

  private def repoWindows(rows: (String, Instant, Long)*): Unit = {
    import spark.implicits._
    rows.toDF("repo", "windowStart", "attention").createOrReplaceTempView(Views.RepoWindows)
  }

  private def trending(rows: (String, Seq[String])*): Unit = {
    import spark.implicits._
    rows.map { case (time, repos) => TrendingSnapshot(Instant.parse(time), "test", repos) }.toDF()
      .createOrReplaceTempView(Views.TrendingSnapshots)
  }

  test("the day is a whole UTC day, the Trending comparison also covers the next one") {
    assertEquals(day, DayRange(Instant.parse("2025-03-12T00:00:00Z"), Instant.parse("2025-03-13T00:00:00Z")))
    assertEquals(day.nextDayEnd, Instant.parse("2025-03-14T00:00:00Z"))
  }

  test("peak hours: events per hour and type, only this day, with the windows each hour has") {
    windows(
      at("00:00") -> Some(Map("PushEvent" -> 10L, "WatchEvent" -> 2L)),
      at("00:55") -> Some(Map("PushEvent" -> 5L)),
      at("01:00") -> Some(Map("PushEvent" -> 7L)), // no star this hour: no row for it
      at("01:05") -> None,                         // only its distinct users are written so far
      at("23:55") -> Some(Map("WatchEvent" -> 1L)),
      Instant.parse("2025-03-11T23:55:00Z") -> Some(Map("PushEvent" -> 1000L)),
      Instant.parse("2025-03-13T00:00:00Z") -> Some(Map("PushEvent" -> 1000L))
    )
    assertEquals(
      InsightQueries.peakHours(spark, day),
      Seq(
        PeakHourRow(0, "PushEvent", 15, 2),
        PeakHourRow(0, "WatchEvent", 2, 2),
        PeakHourRow(1, "PushEvent", 7, 1),
        PeakHourRow(23, "WatchEvent", 1, 1)
      )
    )
  }

  test("US7 scenario 2: a trend lasts from its alert's start until it closes; active alerts and other days are left out") {
    val long   = TestAlert.closed("a/x", "2025-03-12T01:00:00Z", 65)
    val short  = TestAlert.closed("a/x", "2025-03-12T02:20:00Z", 25) // the same repo again: its own trend
    val across = TestAlert.closed("b/y", "2025-03-12T23:50:00Z", 30) // closed after midnight, started today
    alerts(short, long, across,
      TestAlert.active("c/z", "2025-03-12T23:30:00Z", 10),
      TestAlert.closed("d/w", "2025-03-11T23:55:00Z", 90),
      TestAlert.closed("d/w", "2025-03-13T00:00:00Z", 90))
    assertEquals(
      InsightQueries.trendDurations(spark, day),
      Seq(long, across, short).map(a => TrendDurationRow(a.repo, a._id, a.start, a.end.get, a.durationMinutes))
    )
    assertEquals(InsightQueries.activeAlerts(spark, day), 1L)
  }

  test("categories: alerts per category, active ones too; without an LLM answer they count as unexplained") {
    alerts(
      TestAlert.closed("a/x", "2025-03-12T01:00:00Z", 5, Some(AlertCategory.DevTool)),
      TestAlert.closed("a/x", "2025-03-12T03:00:00Z", 5, Some(AlertCategory.DevTool)),
      TestAlert.active("b/y", "2025-03-12T23:00:00Z", 5, Some(AlertCategory.AiAgent)),
      TestAlert.closed("c/z", "2025-03-12T04:00:00Z", 5),
      TestAlert.closed("c/z", "2025-03-12T05:00:00Z", 5),
      TestAlert.closed("c/z", "2025-03-12T06:00:00Z", 5),
      TestAlert.closed("d/w", "2025-03-11T06:00:00Z", 5, Some(AlertCategory.Security))
    )
    assertEquals(
      InsightQueries.topCategories(spark, day),
      Seq(CategoryCountRow("unexplained", 3), CategoryCountRow("dev_tool", 2), CategoryCountRow("ai_agent", 1))
    )
  }

  test("Trending: earlier, later, already trending, never alerted; names match in any letter case") {
    trending(
      "2025-03-11T10:00:00Z" -> Seq("old/Trend", "gone/before"),
      "2025-03-12T02:00:00Z" -> Seq("old/Trend", "Late/Repo"),
      "2025-03-13T06:30:00Z" -> Seq("early/repo", "quiet/repo", "unseen/repo"),
      "2025-03-14T00:00:00Z" -> Seq("after/range")
    )
    val old   = TestAlert.closed("old/Trend", "2025-03-12T01:00:00Z", 5)
    val late  = TestAlert.closed("late/repo", "2025-03-12T03:30:00Z", 5)
    val early = TestAlert.closed("early/repo", "2025-03-12T10:00:00Z", 5)
    alerts(old, late, early,
      TestAlert.active("early/repo", "2025-03-12T20:00:00Z", 5), // its second alert: the first one counts
      TestAlert.closed("not/listed", "2025-03-12T10:00:00Z", 5))
    repoWindows(
      ("early/repo", at("10:00"), 30L), ("early/repo", at("11:00"), 12L), ("quiet/repo", at("09:00"), 7L),
      ("old/Trend", at("01:00"), 11L), ("late/repo", at("03:30"), 15L),
      ("quiet/repo", Instant.parse("2025-03-11T09:00:00Z"), 99L) // the day before
    )
    def ts(s: String) = Instant.parse(s)
    assertEquals(
      InsightQueries.trendingLead(spark, day),
      Seq(
        TrendingLeadRow("old/Trend", ts("2025-03-11T10:00:00Z"), alreadyTrending = true, 11, Some(old._id), Some(old.start), None),
        TrendingLeadRow("Late/Repo", ts("2025-03-12T02:00:00Z"), alreadyTrending = false, 15, Some(late._id), Some(late.start), Some(-1.5)),
        TrendingLeadRow("early/repo", ts("2025-03-13T06:30:00Z"), alreadyTrending = false, 30, Some(early._id), Some(early.start), Some(20.5)),
        TrendingLeadRow("quiet/repo", ts("2025-03-13T06:30:00Z"), alreadyTrending = false, 7, None, None, None),
        TrendingLeadRow("unseen/repo", ts("2025-03-13T06:30:00Z"), alreadyTrending = false, 0, None, None, None)
      )
    )
  }

  test("no alerts (live mode): empty results, not an error") {
    alerts()
    assertEquals(InsightQueries.trendDurations(spark, day), Nil)
    assertEquals(InsightQueries.topCategories(spark, day), Nil)
    assertEquals(InsightQueries.activeAlerts(spark, day), 0L)
  }

  test("the committed Trending pages of 12 March: 14 snapshots, 29 repos over the two days, 12 of them new") {
    val pages = TrendingPages.load(spark, date).getOrElse(fail("no trending/2025-03-12.jsonl"))
    val rows  = pages.collect().sortBy(_.at)
    assertEquals(rows.length, 14)
    assertEquals((rows.head.at, rows.last.at), (Instant.parse("2025-03-11T04:08:40Z"), Instant.parse("2025-03-13T17:13:46Z")))
    rows.foreach(r => assert(r.repos.size >= 12 && r.repos.forall(_.matches("[^/\\s]+/[^/\\s]+")), r.toString))

    pages.createOrReplaceTempView(Views.TrendingSnapshots)
    alerts()
    repoWindows()
    val listed = InsightQueries.trendingLead(spark, day)
    assertEquals(listed.size, 29)
    assertEquals(listed.count(!_.alreadyTrending), 12)
    assert(!listed.exists(_.repo.equalsIgnoreCase("microsoft/typescript-go")))
  }

  test("a day without archived Trending pages has none to compare with") {
    assertEquals(TrendingPages.load(spark, LocalDate.parse("2026-12-12")), None)
  }
}
