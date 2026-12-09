package starstorm.streaming.alerts

import starstorm.common.model.{AlertChange, AlertChangeKind, AlertStatus, RepoWindow}
import starstorm.streaming.windows.SparkSuite

import Rw.at

/** Opening, updating and closing alert episodes (US2 scenarios 1, 4 and 5), without streaming. */
class EpisodesSpec extends SparkSuite {

  private lazy val episodes = Episodes(Rules.baseline(spark, "a/x" -> 2.0), windowMinutes = 5, closeAfterQuietWindows = 3)

  /** All changes for repo a/x from these windows, starting with no open alert. */
  private def run(rows: RepoWindow*): (Option[OpenAlert], Seq[AlertChange]) = {
    val (open, updates) = episodes.onWindows("a/x", None, rows)
    (open, updates.map(_.change))
  }

  test("US2 scenario 1: the first spiking window opens an alert with repo, window, score and baseline") {
    val (open, changes) = run(Rw("a/x", "15:00", 9), Rw("a/x", "15:05", 12))
    val c = changes.single
    assertEquals((c.change, c.status), (AlertChangeKind.Opened, AlertStatus.Active))
    assertEquals(c.alertId, "a/x|2025-03-12T15:05:00Z")
    assertEquals((c.repo, c.start, c.windowEnd, c.end), ("a/x", at("15:05"), at("15:10"), None))
    assertEquals((c.latestScore, c.peakScore, c.baseline, c.rule), (12L, 12L, Some(2.0), "baseline"))
    assertEquals(open.map(_.start), Some(at("15:05")))
  }

  test("US2 scenario 4: spiking again updates the same alert in place: latest, peak, duration so far") {
    val (_, changes) = run(Rw("a/x", "15:05", 30), Rw("a/x", "15:10", 50), Rw("a/x", "15:15", 20))
    assertEquals(changes.map(_.change), Seq(AlertChangeKind.Opened, AlertChangeKind.Updated, AlertChangeKind.Updated))
    assertEquals(changes.map(_.alertId).distinct, Seq("a/x|2025-03-12T15:05:00Z"))
    val last = changes.last
    assertEquals((last.latestScore, last.peakScore, last.status), (20L, 50L, AlertStatus.Active))
    assertEquals(Episodes.toDoc(AlertUpdate(last, 0.0)).durationMinutes, 15L) // 15:05 to the end of the 15:15 window
  }

  test("US2 scenario 5: 3 windows without a spike close it with start, end, duration and peak") {
    // spikes 15:05-15:15, then quiet rows (attention > 0 but no spike) at 15:15, 15:20, 15:25
    val (open, changes) = run(Rw("a/x", "15:05", 30), Rw("a/x", "15:10", 40), Rw("a/x", "15:15", 3), Rw("a/x", "15:20", 4), Rw("a/x", "15:25", 5))
    assertEquals(open, None)
    val closed = changes.last
    assertEquals((closed.change, closed.status), (AlertChangeKind.Closed, AlertStatus.Closed))
    assertEquals((closed.start, closed.end, closed.windowEnd), (at("15:05"), Some(at("15:15")), at("15:30")))
    assertEquals(closed.peakScore, 40L)
    val doc = Episodes.toDoc(AlertUpdate(closed, 0.0))
    assertEquals((doc.durationMinutes, doc.status, doc.end, doc.updatedAt), (10L, AlertStatus.Closed, Some(at("15:15")), at("15:30")))
  }

  test("2 quiet windows keep it open; a spike in the 3rd keeps the same alert") {
    val (open, changes) = run(Rw("a/x", "15:05", 30), Rw("a/x", "15:10", 3), Rw("a/x", "15:15", 4), Rw("a/x", "15:20", 25))
    assertEquals(changes.map(_.change), Seq(AlertChangeKind.Opened, AlertChangeKind.Updated))
    assertEquals(open.map(o => (o.start, o.lastSpikeEnd)), Some((at("15:05"), at("15:25"))))
  }

  test("quiet windows without rows count too, and a later spike opens a new alert") {
    // spike at 15:05, no rows 15:10-15:20 (attention 0), spike again at 15:30
    val (open, changes) = run(Rw("a/x", "15:05", 30), Rw("a/x", "15:30", 15))
    assertEquals(changes.map(_.change), Seq(AlertChangeKind.Opened, AlertChangeKind.Closed, AlertChangeKind.Opened))
    assertEquals(changes(1).windowEnd, at("15:25")) // closed at the end of the 3rd quiet window
    assertEquals(changes(2).alertId, "a/x|2025-03-12T15:30:00Z")
    assertEquals(open.map(_.start), Some(at("15:30")))
  }

  test("windows arrive in any order within a batch; a window Q1 sends again is skipped") {
    val (open, changes) = run(Rw("a/x", "15:10", 40), Rw("a/x", "15:05", 30), Rw("a/x", "15:05", 30))
    assertEquals(changes.map(c => (c.change, c.latestScore)), Seq((AlertChangeKind.Opened, 30L), (AlertChangeKind.Updated, 40L)))
    // and across batches: the same windows again change nothing
    val (again, none) = episodes.onWindows("a/x", open, Seq(Rw("a/x", "15:05", 30), Rw("a/x", "15:10", 40)))
    assertEquals((again, none), (open, Seq.empty))
  }

  test("a repo without a spike never gets an alert") {
    assertEquals(run(Rw("a/x", "15:00", 9), Rw("a/x", "15:05", 9)), (None, Seq.empty))
  }

  implicit private class Single[A](xs: Seq[A]) {
    def single: A = { assertEquals(xs.size, 1, s"expected one, got $xs"); xs.head }
  }
}
