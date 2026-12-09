package starstorm.streaming.alerts

import starstorm.common.model.AlertChangeKind
import starstorm.streaming.windows.SparkSuite

import Rw.at

/** The star-farm check and the suspicious badge (F11, US4 scenarios 1 and 2), without streaming. */
class StarFarmSpec extends SparkSuite {

  private val WindowMs = 300000L

  private def ms(hm: String): Long = at(hm).toEpochMilli

  /** `actor` starring `n` other repos in the window starting at `hm`. */
  private def farmStars(actor: String, hm: String, n: Int): Seq[Star] = (1 to n).map(i => Star(s"other/r$i", actor, ms(hm)))

  private def windows(stars: Seq[Star], min: Long = 50): StarWindows = {
    val w = new StarWindows(Seq.empty, WindowMs, min)
    stars.foreach(w.add)
    w
  }

  test("US4 scenario 2: an account with 50 stars in the last hour is a star farm; 49 is not") {
    val w = windows(farmStars("farm", "15:00", 30) ++ farmStars("farm", "15:40", 20) ++ farmStars("almost", "15:20", 49))
    assert(w.isFarm("farm", ms("15:40")))
    assert(!w.isFarm("almost", ms("15:40")))
  }

  test("only the last hour counts: stars more than an hour before the window don't") {
    val w = windows(farmStars("farm", "14:00", 30) ++ farmStars("farm", "14:55", 20))
    assert(w.isFarm("farm", ms("14:55"))) // the hour ending 15:00 holds the windows 14:00 to 14:55
    assert(!w.isFarm("farm", ms("15:00"))) // the hour ending 15:05 starts at 14:05: 14:00 is out
    assert(!w.isFarm("farm", ms("14:50")))
  }

  test("an account starring the same repo twice in a window counts once") {
    val again = farmStars("farm", "15:00", 30) ++ farmStars("farm", "15:00", 30)
    val w     = windows(again)
    assert(!w.isFarm("farm", ms("15:00")))
    assertEquals(w.count("other/r1", ms("15:00")), StarCount(1, 0))
  }

  test("a repo's stars in a window: distinct stargazers and how many are star farms") {
    val stars = farmStars("farm", "15:00", 60) ++ Seq("farm", "alice", "bob").map(a => Star("a/x", a, ms("15:05")))
    val w     = windows(stars)
    assertEquals(w.count("a/x", ms("15:05")), StarCount(3, 1))
    assertEquals(w.count("a/x", ms("15:10")), StarCount.None)
  }

  test("state round trip: the stored windows give the same counts; pruning drops what Q2 can't use") {
    val w = windows(farmStars("farm", "15:00", 60) :+ Star("a/x", "farm", ms("15:55")))
    val restored = new StarWindows(w.toState, WindowMs, 50)
    assertEquals(restored.count("a/x", ms("15:55")), StarCount(1, 1))
    restored.prune(ms("16:00")) // the 15:55 window ends at the watermark: still to come
    assertEquals(restored.count("a/x", ms("15:55")), StarCount(1, 1), "the 15:00 sketch is kept for its hour")
    restored.prune(ms("16:05")) // now it ends before the watermark: its stars and the 15:00 sketch go
    assertEquals(restored.count("a/x", ms("15:55")), StarCount.None)
    assert(!restored.isFarm("farm", ms("16:00")))
    restored.prune(ms("17:05"))
    assert(restored.isEmpty)
  }

  private lazy val episodes = Episodes(Rules.baseline(spark, "a/x" -> 2.0), windowMinutes = 5, closeAfterQuietWindows = 3)

  test("US4 scenario 1: more than half of the episode's stars from star farms → suspicious, re-checked each window") {
    // 15:05: 3 stars, 2 from star farms (2/3 → suspicious); 15:10: 4 more, none from farms (2/7 → not)
    val counts = Map(at("15:05") -> StarCount(3, 2), at("15:10") -> StarCount(4, 0))
    val (open, changes) = episodes.onWindows("a/x", None, Seq(Rw("a/x", "15:05", 30), Rw("a/x", "15:10", 40)), w => counts(w.windowStart))
    assertEquals(changes.map(u => (u.change.change, u.change.suspicious)), Seq((AlertChangeKind.Opened, true), (AlertChangeKind.Updated, false)))
    assertEqualsDouble(changes.head.starFarmShare, 2.0 / 3, 1e-9)
    assertEqualsDouble(changes(1).starFarmShare, 2.0 / 7, 1e-9)
    assertEquals(open.map(o => (o.stars, o.farmStars)), Some((7L, 2L)))
    assertEqualsDouble(Episodes.toDoc(changes(1)).starFarmShare, 2.0 / 7, 1e-9)
  }

  test("exactly half is not suspicious; stars of quiet windows while open count too") {
    val counts = Map(at("15:05") -> StarCount(2, 1), at("15:10") -> StarCount(2, 2), at("15:15") -> StarCount(0, 0))
    val (_, changes) = episodes.onWindows(
      "a/x",
      None,
      Seq(Rw("a/x", "15:05", 30), Rw("a/x", "15:10", 3), Rw("a/x", "15:15", 30)),
      w => counts(w.windowStart)
    )
    assertEquals(changes.map(_.change.suspicious), Seq(false, true)) // 1/2, then 3/4 after the quiet 15:10 window
  }

  test("a window before the alert opens doesn't count") {
    val counts = Map(at("15:00") -> StarCount(5, 5), at("15:05") -> StarCount(4, 0))
    val (open, _) = episodes.onWindows("a/x", None, Seq(Rw("a/x", "15:00", 5), Rw("a/x", "15:05", 30)), w => counts(w.windowStart))
    assertEquals(open.map(o => (o.stars, o.farmStars)), Some((4L, 0L)))
  }
}
