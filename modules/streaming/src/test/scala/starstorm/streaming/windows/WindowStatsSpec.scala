package starstorm.streaming.windows

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{DataFrame, Row, SQLContext}
import org.apache.spark.sql.execution.streaming.MemoryStream

import starstorm.common.model.{GhEvent, RepoScore}

import Ev._

/** Q1's per-window numbers: distinct users (STA-15) and the top 10 (STA-16). */
class WindowStatsSpec extends SparkSuite {

  private def clean(events: Seq[GhEvent]) = {
    import spark.implicits._
    EventStream.clean(events.toDS(), watermarkMinutes = 10)
  }

  /** (window start, approx, exact) for each window. */
  private def users(events: GhEvent*): Map[String, (Long, Long)] =
    WindowCounts
      .windowUsers(clean(events), windowMinutes = 5, rsd = 0.02)
      .collect()
      .map(r => r.getAs[java.sql.Timestamp]("windowStart").toInstant.toString -> (r.getLong(2), r.getLong(3)))
      .toMap

  test("distinct users: each person once per window, across all repos and event types; bots don't count") {
    val got = users(
      star("1", "a/x", "alice", "15:00:10"),
      push("2", "b/y", "alice", "15:01:00"),     // alice again, another repo
      fork("3", "c/z", "bob", "15:02:00"),
      push("4", "a/x", "dependabot[bot]", "15:03:00"),
      push("5", "a/x", "carol", "15:04:59"),
      push("6", "a/x", "alice", "15:05:00")      // next window
    )
    assertEquals(got, Map("2025-03-12T15:00:00Z" -> (3L, 3L), "2025-03-12T15:05:00Z" -> (1L, 1L)))
  }

  // One window's error is random (standard deviation rsd), so one window is checked against 3 x rsd; the
  // 2% average over a day's windows (SC-003) is measured by HllExperiment.
  test("with 5,000 users in a window the HyperLogLog++ estimate (rsd 0.02) is within 6% of exact") {
    val events = (1 to 5000).map(i => push(s"e$i", s"r/${i % 40}", s"user$i", f"15:${i % 5}%02d:${i % 60}%02d"))
    val (approx, exact) = users(events: _*)("2025-03-12T15:00:00Z")
    assertEquals(exact, 5000L)
    assert(math.abs(approx - exact).toDouble / exact <= 0.06, s"approx $approx vs exact $exact")
  }

  test("top 10 per window: both lists in each window; fewer than 10 repos; no stars or forks gives empty lists") {
    import spark.implicits._
    val busy = (1 to 12).flatMap(r => (1 to r).map(u => star(s"s$r-$u", f"busy/$r%02d", s"u$u", "15:01:00")))
    val few  = Seq(star("f1", "few/a", "x", "15:06:00"), fork("f2", "few/b", "y", "15:07:00"))
    val none = Seq(push("p1", "quiet/a", "z", "15:11:00"))
    val rows = WindowCounts.repoWindows(clean(busy ++ few ++ none), windowMinutes = 5)

    val tops = WindowCounts.windowTop10(rows, epsilon = 0.001, delta = 0.01).collect().map(t => t.windowStart.toString -> t).toMap
    assertEquals(tops.keySet, Set("2025-03-12T15:00:00Z", "2025-03-12T15:05:00Z", "2025-03-12T15:10:00Z"))

    val busyTop = tops("2025-03-12T15:00:00Z")
    assertEquals(busyTop.top10Exact, (12 to 3 by -1).map(r => RepoScore(f"busy/$r%02d", r.toLong)))
    assertEquals(busyTop.top10Approx, busyTop.top10Exact)

    assertEquals(tops("2025-03-12T15:05:00Z").top10Exact, Seq(RepoScore("few/b", 2L), RepoScore("few/a", 1L)))
    assertEquals(tops("2025-03-12T15:10:00Z").top10Exact, Seq.empty)
    assertEquals(tops("2025-03-12T15:10:00Z").top10Approx, Seq.empty)
    assert(rows.where($"attention" > 0).count() == 14L)
  }

  test("distinct users on a stream: one row per window, once the watermark passes it; repeats across batches count once") {
    implicit val ctx: SQLContext = spark.sqlContext
    import spark.implicits._
    val input = MemoryStream[GhEvent]
    val rows  = ArrayBuffer.empty[Row]
    val collect: (DataFrame, Long) => Unit = (batch, _) => { val got = batch.collect(); rows.synchronized(rows ++= got) }
    val query = WindowCounts
      .windowUsers(EventStream.clean(input.toDS(), watermarkMinutes = 10), windowMinutes = 5, rsd = 0.02)
      .writeStream
      .outputMode("append")
      .option("checkpointLocation", tempDir("q1-users").toString)
      .foreachBatch(collect)
      .start()
    def batch(events: GhEvent*): Unit = { input.addData(events); query.processAllAvailable() }

    batch(star("1", "a/x", "alice", "15:00:10"), push("2", "b/y", "bob", "15:01:00"))
    batch(star("1", "a/x", "alice", "15:00:10"), push("3", "b/y", "carol", "15:02:00"))
    assert(rows.isEmpty, s"nothing is final yet, got $rows")
    batch(push("4", "z/z", "zed", "17:00:00"))
    batch(push("5", "z/z", "zed", "17:00:01"))
    query.stop()

    val got = rows.map(r => r.getAs[java.sql.Timestamp]("windowStart").toInstant.toString -> (r.getLong(2), r.getLong(3)))
    assertEquals(got.toList, List("2025-03-12T15:00:00Z" -> (3L, 3L)))
  }
}
