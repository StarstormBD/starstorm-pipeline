package starstorm.batch.insights

import java.time.{Instant, LocalDate}
import java.util.Date

import scala.collection.JavaConverters._

import org.bson.Document

import starstorm.batch.baselines.SparkSuite
import starstorm.batch.eval.{MongoTestSupport, TestConfig}
import starstorm.common.config.MongoConfig
import starstorm.common.model._
import starstorm.common.mongo.Collections

/** The whole insights job on a real MongoDB (skipped when none answers): what it reads, the stored shape, reruns. */
class InsightsJobSpec extends SparkSuite with MongoTestSupport {

  // SparkSuite stops Spark, MongoTestSupport drops the database: both must run.
  override def afterAll(): Unit = try super[MongoTestSupport].afterAll() finally super[SparkSuite].afterAll()

  private val day  = LocalDate.parse("2025-03-12")
  private val runs = Instant.parse("2026-12-12T10:00:00.123456Z")

  private def mongo = MongoConfig(sys.env.getOrElse("STARSTORM_TEST_MONGO_URI", "mongodb://localhost:27017"), db.getName)

  private def date(s: String): Date = Date.from(Instant.parse(s))

  private def insert(collection: String, docs: Document*): Unit = { db.getCollection(collection).insertMany(docs.asJava); () }

  private def insight(query: String): Document =
    db.getCollection(Collections.Insights).find(new Document("query", query)).first()

  private def rowsOf(doc: Document): Seq[Document] = doc.getList("rows", classOf[Document]).asScala.toList

  /** As Q1, Q2 and the explainer store them, other fields included. */
  private def alert(repo: String, start: String, end: Option[String], minutes: Long): Document =
    new Document("_id", s"$repo|$start")
      .append("repo", repo)
      .append("status", if (end.isDefined) AlertStatus.Closed else AlertStatus.Active)
      .append("start", date(start))
      .append("end", end.map(date).orNull)
      .append("durationMinutes", Long.box(minutes))
      .append("peakScore", Long.box(20))

  private def storeDay(): Unit = {
    insert(Collections.Windows,
      new Document("_id", "2025-03-12T01:00:00Z")
        .append("windowStart", date("2025-03-12T01:00:00Z"))
        .append("totalEvents", Long.box(12))
        .append("eventsByType", new Document("PushEvent", Long.box(9)).append("WatchEvent", Long.box(3)))
        .append("top10Exact", java.util.Collections.emptyList()),
      new Document("_id", "2025-03-12T01:05:00Z").append("distinctUsersExact", Long.box(4)) // totals not written yet
    )
    insert(Collections.RepoWindows,
      new Document("_id", "camel-ai/camel|2025-03-12T01:05:00Z").append("repo", "camel-ai/camel")
        .append("windowStart", date("2025-03-12T01:05:00Z")).append("attention", Long.box(12)))
    insert(Collections.Alerts,
      alert("camel-ai/camel", "2025-03-12T01:05:00Z", Some("2025-03-12T01:10:00Z"), 5),
      alert("microsoft/typescript-go", "2025-03-12T23:00:00Z", None, 10))
  }

  test("the four insights are stored with the contract's shape, before the explainer has answered anything") {
    needsMongo()
    storeDay()
    val stored = InsightsJob.run(spark, mongo, day, runs)
    assertEquals(stored.toSet, InsightQuery.All)
    assertEquals(db.getCollection(Collections.Insights).countDocuments(), 4L)

    val peak = insight(InsightQuery.PeakHours)
    assertEquals(peak.getString("_id"), "peak_hours|2025-03-12T00:00:00Z|2025-03-13T00:00:00Z")
    assertEquals(peak.getDate("from"), date("2025-03-12T00:00:00Z"))
    assertEquals(peak.getDate("to"), date("2025-03-13T00:00:00Z"))
    assertEquals(peak.getDate("computedAt"), date("2026-12-12T10:00:00.123Z"))
    assertEquals(
      rowsOf(peak),
      Seq(("PushEvent", 9L), ("WatchEvent", 3L)).map { case (t, n) =>
        new Document("hour", Int.box(1)).append("eventType", t).append("events", Long.box(n)).append("windows", Int.box(1))
      }
    )

    assertEquals(
      rowsOf(insight(InsightQuery.TrendDuration)),
      Seq(
        new Document("repo", "camel-ai/camel")
          .append("alertId", "camel-ai/camel|2025-03-12T01:05:00Z")
          .append("start", date("2025-03-12T01:05:00Z"))
          .append("end", date("2025-03-12T01:10:00Z"))
          .append("durationMinutes", Long.box(5))
      )
    )
    assertEquals(
      rowsOf(insight(InsightQuery.TopCategories)),
      Seq(new Document("category", "unexplained").append("alerts", Long.box(2)))
    )

    val lead = rowsOf(insight(InsightQuery.TrendingLead))
    assertEquals(lead.size, 29)
    assertEquals(lead.head.getString("repo"), "camel-ai/camel")
    assertEquals(lead.head.getDate("alertStart"), date("2025-03-12T01:05:00Z"))
    assertEquals(lead.head.getLong("peakAttention"), Long.box(12))
    assert(!lead.head.containsKey("hoursEarlier"), "already trending: no lead, and the empty field is left out")
    assert(lead.tail.forall(r => !r.containsKey("alertId")), "only camel alerted")
  }

  test("a rerun after the explainer replaces the day's documents; other days stay") {
    needsMongo()
    storeDay()
    insert(Collections.Insights, new Document("_id", "peak_hours|2025-03-11T00:00:00Z|2025-03-12T00:00:00Z").append("query", "other"))
    InsightsJob.run(spark, mongo, day, runs)
    db.getCollection(Collections.Alerts).updateOne(
      new Document("repo", "camel-ai/camel"),
      new Document("$set", new Document("category", AlertCategory.AiAgent).append("reason", "A framework for agents."))
    )
    InsightsJob.run(spark, mongo, day, runs.plusSeconds(60))

    assertEquals(db.getCollection(Collections.Insights).countDocuments(), 5L)
    val categories = insight(InsightQuery.TopCategories)
    assertEquals(categories.getDate("computedAt"), date("2026-12-12T10:01:00.123Z"))
    assertEquals(rowsOf(categories).map(_.getString("category")), Seq("ai_agent", "unexplained"))
  }

  test("a day with no windows stops with a message and stores nothing") {
    needsMongo()
    val e = intercept[IllegalArgumentException](InsightsJob.run(spark, mongo, day, runs))
    assert(e.getMessage.contains("No windows of 2025-03-12"), e.getMessage)
    assertEquals(db.getCollection(Collections.Insights).countDocuments(), 0L)
  }

  test("a live day: no alerts and no archived Trending pages, so three insights, two of them empty") {
    needsMongo()
    insert(Collections.Windows,
      new Document("_id", "2026-12-12T09:00:00Z").append("windowStart", date("2026-12-12T09:00:00Z"))
        .append("eventsByType", new Document("PushEvent", Long.box(50))))
    val stored = InsightsJob.run(spark, mongo, LocalDate.parse("2026-12-12"), runs)
    assertEquals(stored, Seq(InsightQuery.PeakHours, InsightQuery.TrendDuration, InsightQuery.TopCategories))
    assertEquals(rowsOf(insight(InsightQuery.TrendDuration)), Nil)
    assertEquals(rowsOf(insight(InsightQuery.TopCategories)), Nil)
  }

  test("the default day: the replayed one; live, the day it was 2 hours ago") {
    val replay = TestConfig.config.copy(source = SourceName.Replay)
    val live   = replay.copy(source = SourceName.Live)
    assertEquals(InsightsJob.defaultDay(replay, runs), LocalDate.parse(replay.replay.date))
    assertEquals(InsightsJob.defaultDay(live, Instant.parse("2026-12-12T01:10:00Z")), LocalDate.parse("2026-12-11"))
    assertEquals(InsightsJob.defaultDay(live, Instant.parse("2026-12-12T02:10:00Z")), LocalDate.parse("2026-12-12"))
  }
}
