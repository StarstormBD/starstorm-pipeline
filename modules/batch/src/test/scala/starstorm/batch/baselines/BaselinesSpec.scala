package starstorm.batch.baselines

import java.nio.file.Paths
import java.time.{Instant, LocalDate}

import starstorm.common.model.{BaselineDoc, GhEvent}

import Ev._

/** The baseline rules (FR-006, US2) on small static data. */
class BaselinesSpec extends SparkSuite {

  private val days       = BaselineDays.before(LocalDate.parse("2025-03-12"))
  private val computedAt = Instant.parse("2025-03-12T00:00:00Z")
  private val FullDays   = 576L // 2 days × 24 hours × 12 five-minute windows

  private def baselines(events: GhEvent*): Map[String, BaselineDoc] = {
    import spark.implicits._
    Baselines
      .compute(events.toDS(), days, windowMinutes = 5, windows = FullDays, computedAt)
      .collect()
      .map(d => d._id -> d)
      .toMap
  }

  private def assertClose(actual: Double, expected: Double): Unit =
    assertEqualsDouble(actual, expected, 1e-12)

  test("the baseline days are the 2 days before the processed day, and their 48 hour files") {
    assertEquals(days.labels, Seq("2025-03-10", "2025-03-11"))
    assertEquals(days.from, Instant.parse("2025-03-10T00:00:00Z"))
    assertEquals(days.until, Instant.parse("2025-03-12T00:00:00Z"))

    val files = days.hourFiles(Paths.get("data")).map(_.getFileName.toString)
    assertEquals(files.size, 48)
    assertEquals(files.head, "2025-03-10-0.json.gz")
    assertEquals(files.last, "2025-03-11-23.json.gz")
  }

  test("mean and stddev are over all windows of the 2 days, zeros included") {
    val docs = baselines(
      // 10 March 15:00 window: 3 stars -> attention 3
      star("1", "a/x", "alice", "2025-03-10T15:00:10"),
      star("2", "a/x", "bob", "2025-03-10T15:01:00"),
      star("3", "a/x", "carol", "2025-03-10T15:04:59"),
      // 11 March 08:05 window: 1 fork -> attention 2
      fork("4", "a/x", "dave", "2025-03-11T08:07:00")
    )
    val d = docs("a/x")
    // values: 3, 2 and 574 zeros. mean = 5/576; variance = (576 * 13 - 25) / 576^2
    assertClose(d.meanAttention, 5.0 / 576)
    assertClose(d.stddevAttention, math.sqrt(576.0 * 13 - 25) / 576)
    assertEquals(d.windows, FullDays)
    assertEquals(d.days, Seq("2025-03-10", "2025-03-11"))
    assertEquals(d.computedAt, computedAt)
  }

  test("attention counts like Q1: no bots, each event id once, distinct users, forks count twice") {
    val docs = baselines(
      star("1", "a/x", "dependabot[bot]", "2025-03-10T15:00:10"), // bot: ignored
      star("2", "a/x", "alice", "2025-03-10T15:00:20"),
      star("2", "a/x", "alice", "2025-03-10T15:00:20"),           // same event id again
      star("3", "a/x", "alice", "2025-03-10T15:02:00"),           // alice again (unstar + star): one user
      fork("4", "a/x", "bob", "2025-03-10T15:03:00"),
      fork("5", "a/x", "github-actions[bot]", "2025-03-10T15:03:30")
    )
    // one window with 1 star (alice) + 2 x 1 fork (bob) = 3
    assertClose(docs("a/x").meanAttention, 3.0 / 576)
  }

  test("US2 scenario 2: a repo with no stars or forks in the 2 days gets no baseline") {
    val docs = baselines(
      push("1", "a/pushes-only", "alice", "2025-03-10T15:00:00"),
      star("2", "a/bots-only", "renovate[bot]", "2025-03-11T09:00:00"),
      star("3", "a/x", "alice", "2025-03-11T09:00:00")
    )
    assertEquals(docs.keySet, Set("a/x"))
  }

  test("only the 2 days before count: a spike on the processed day can't raise its own baseline") {
    val docs = baselines(
      star("1", "a/x", "alice", "2025-03-09T23:59:59"), // the day before the baseline days
      star("2", "a/x", "bob", "2025-03-10T00:00:00"),   // first second of the baseline: counted
      star("3", "a/x", "carol", "2025-03-11T23:59:59"), // last second of the baseline: counted
      star("4", "a/x", "dave", "2025-03-12T00:00:00"),  // the processed day
      star("5", "a/new", "erin", "2025-03-12T15:00:00") // only on the processed day: no baseline
    )
    assertEquals(docs.keySet, Set("a/x"))
    assertClose(docs("a/x").meanAttention, 2.0 / 576)
  }

  test("a steadily popular repo gets a high baseline with a small spread; a one-off burst a low mean and a wide spread") {
    // a/steady: 4 stars in every window of the 2 days; a/burst: 40 stars in one window
    val steady = for {
      w <- 0 until 576
      u <- 0 until 4
    } yield {
      val t = Instant.parse("2025-03-10T00:00:00Z").plusSeconds(w * 300L + u)
      GhEvent(s"s-$w-$u", "WatchEvent", "a/steady", s"user-$u", t)
    }
    val burst = (0 until 40).map(u => star(s"b-$u", "a/burst", s"user-$u", "2025-03-11T12:00:00"))
    val docs  = baselines(steady ++ burst: _*)

    assertClose(docs("a/steady").meanAttention, 4.0)
    assertClose(docs("a/steady").stddevAttention, 0.0)
    assertClose(docs("a/burst").meanAttention, 40.0 / 576)
    assert(docs("a/burst").stddevAttention > docs("a/burst").meanAttention * 10)
  }

  test("meanAndStddev: exact integer arithmetic, population standard deviation") {
    assertEquals(Baselines.meanAndStddev(total = 8, totalOfSquares = 16, windows = 4), (2.0, 0.0))  // 2, 2, 2, 2
    val (mean, stddev) = Baselines.meanAndStddev(total = 4, totalOfSquares = 16, windows = 4)      // 4, 0, 0, 0
    assertClose(mean, 1.0)
    assertClose(stddev, math.sqrt(3.0))
    intercept[IllegalArgumentException](Baselines.meanAndStddev(1, 1, windows = 0))
  }
}
