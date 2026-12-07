package starstorm.streaming.windows

import starstorm.common.kafka.Json
import starstorm.common.model.{EnrichReason, GhEvent, RefType, RepoToEnrich, RepoWindow}

import Ev._

/** The counting rules of Q1 on static data (no streaming, no watermark). */
class WindowCountsSpec extends SparkSuite {

  private def repoWindows(events: GhEvent*): Map[(String, String), RepoWindow] = {
    import spark.implicits._
    WindowCounts
      .repoWindows(EventStream.clean(events.toDS(), watermarkMinutes = 10), windowMinutes = 5)
      .collect()
      .map(w => (w.repo, w.windowStart.toString) -> w)
      .toMap
  }

  test("US1 scenario 2: events from bot accounts don't count") {
    val rows = repoWindows(
      star("1", "a/x", "dependabot[bot]", "15:00:10"),
      fork("2", "a/x", "github-actions[bot]", "15:00:20"),
      push("3", "a/y", "renovate[bot]", "15:00:30"),
      star("4", "a/z", "alice", "15:00:40")
    )
    assertEquals(rows.keySet, Set(("a/z", "2025-03-12T15:00:00Z")))
  }

  test("US1 scenario 3: the same event twice is counted once") {
    val rows = repoWindows(
      star("1", "a/x", "alice", "15:00:10"),
      star("1", "a/x", "alice", "15:00:10"),
      push("2", "a/x", "bob", "15:01:00"),
      push("2", "a/x", "bob", "15:01:00")
    )
    val w = rows(("a/x", "2025-03-12T15:00:00Z"))
    assertEquals(w.eventsByType, Map("WatchEvent" -> 1L, "PushEvent" -> 1L))
    assertEquals(w.stars, 1L)
  }

  test("stars and forks are distinct users; attention = stars + 2 x forks") {
    val rows = repoWindows(
      star("1", "a/x", "alice", "15:00:10"),
      star("2", "a/x", "alice", "15:01:10"), // alice again (unstar + star): still one user
      star("3", "a/x", "bob", "15:02:10"),
      fork("4", "a/x", "carol", "15:03:10"),
      push("5", "a/x", "dave", "15:04:10"),
      push("6", "a/x", "dave", "15:04:20")
    )
    val w = rows(("a/x", "2025-03-12T15:00:00Z"))
    assertEquals(w.windowEnd.toString, "2025-03-12T15:05:00Z")
    assertEquals(w.eventsByType, Map("WatchEvent" -> 3L, "ForkEvent" -> 1L, "PushEvent" -> 2L))
    assertEquals((w.stars, w.forks, w.attention), (2L, 1L, 4L))
  }

  test("windows are 5 minutes of event time: start inclusive, end exclusive") {
    val rows = repoWindows(
      star("1", "a/x", "alice", "15:04:59"),
      star("2", "a/x", "bob", "15:05:00")
    )
    assertEquals(rows.keySet, Set(("a/x", "2025-03-12T15:00:00Z"), ("a/x", "2025-03-12T15:05:00Z")))
    assert(rows.values.forall(_.stars == 1L))
  }

  test("repos with only pushes get a row with attention 0") {
    val rows = repoWindows(push("1", "a/x", "alice", "15:00:10"))
    assertEquals(rows(("a/x", "2025-03-12T15:00:00Z")).attention, 0L)
  }

  test("window totals add up every repo's events per type") {
    import spark.implicits._
    val rows = Seq(
      RepoWindow("a/x", at("15:00:00"), at("15:05:00"), Map("WatchEvent" -> 3L, "PushEvent" -> 1L), 3, 0, 3),
      RepoWindow("a/y", at("15:00:00"), at("15:05:00"), Map("PushEvent" -> 5L), 0, 0, 0),
      RepoWindow("a/x", at("15:05:00"), at("15:10:00"), Map("ForkEvent" -> 2L), 0, 2, 4)
    ).toDS()
    val totals = WindowCounts
      .windowTotals(rows)
      .collect()
      .map(r => r.getAs[java.sql.Timestamp]("windowStart").toInstant.toString -> (r.getAs[Long]("totalEvents"), r.getAs[scala.collection.Map[String, Long]]("eventsByType").toMap))
      .toMap
    assertEquals(
      totals,
      Map(
        "2025-03-12T15:00:00Z" -> (9L, Map("WatchEvent" -> 3L, "PushEvent" -> 6L)),
        "2025-03-12T15:05:00Z" -> (2L, Map("ForkEvent" -> 2L))
      )
    )
  }

  test("new repos with a description become description_only requests; branches, tags and blanks don't") {
    import spark.implicits._
    val events = Seq(
      create("1", "a/web", "15:00:00", description = Some("my new website")),
      create("2", "a/blank", "15:00:01", description = Some("   ")),
      create("3", "a/none", "15:00:02"),
      create("4", "a/web", "15:00:03", refType = RefType.Branch, description = Some("my new website")),
      create("5", "a/web", "15:00:04", refType = RefType.Tag, description = Some("my new website"))
    ).toDS()
    val requests = WindowCounts.newRepoRequests(EventStream.clean(events, 10)).collect().toSeq
    assertEquals(requests, Seq(RepoToEnrich("a/web", EnrichReason.DescriptionOnly, Some("my new website"), at("15:00:00"))))
  }

  test("parse reads the contract JSON and drops records that aren't events") {
    import spark.implicits._
    val good = Seq(
      star("1", "a/x", "alice", "15:00:10"),
      create("2", "a/web", "15:00:00", description = Some("site"))
    )
    val records = (good.map(e => Json.write(e)) ++ Seq("not json", """{"id":"3","repo":"a/x"}""")).toDF("value")
    assertEquals(EventStream.parse(records).collect().toSeq, good)
  }
}
