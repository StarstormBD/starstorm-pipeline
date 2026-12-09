package starstorm.producer

import java.nio.file.{Files, Path}
import java.time.Instant

import starstorm.producer.source.{GhArchiveLiveSource, HourFile}

/** Live mode (F13, R13, US8, spec Edge Cases) on a fake clock and a fake GH Archive: hours are sent as they
  * are published, late files are retried and reported, a missing hour never blocks later ones.
  */
class GhArchiveLiveSourceSpec extends munit.FunSuite {

  private val dataDir = FunFixture[Path](
    setup = _ => Files.createTempDirectory("live"),
    teardown = dir => Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
  )

  private def at(time: String): Instant = Instant.parse(s"2026-12-09T${time}Z")

  /** Hour starting at `time` ("10:00:00"), as GH Archive names it. */
  private def label(time: String): String = HourFile.labelOf(at(time))

  /** Two events of the hour, written out of order (hh:30:00, then hh:00:10), as in real files. */
  private def lines(hourStart: Instant): Seq[String] = {
    val name = HourFile.labelOf(hourStart)
    Seq(TestFiles.rawEvent(s"$name-late", hourStart.plusSeconds(1800)), TestFiles.rawEvent(s"$name-early", hourStart.plusSeconds(10)))
  }

  /** GH Archive's real timing: hour H is published at H+1:05:03. */
  private def publishOnTime(gh: FakeDownloader, hours: String*): Unit =
    hours.foreach(h => gh.publish(label(h), at(h).plusSeconds(3600 + 5 * 60 + 3), lines(at(h))))

  private final class Setup(dir: Path, start: String, resumeAfter: Option[String] = None) {
    val clock  = new FakeClock(at(start))
    val gh     = new FakeDownloader(clock)
    val sink   = new RecordingSink(clock)
    val source = new GhArchiveLiveSource(dir, gh, resumeAfter, clock)
    def runUntil(time: String): Unit       = source.runWhile(sink)(clock.now().isBefore(at(time)))
    def runUntilFiles(n: Int): Unit        = source.runWhile(sink)(sink.files.size < n)
    def finished: Seq[(String, Instant)]   = sink.filesAt(at(start))
  }

  dataDir.test("starts with the hour that ended last, then sends each hour once published, in event-time order") { dir =>
    val s = new Setup(dir, "10:20:00")
    publishOnTime(s.gh, "09:00:00", "10:00:00", "11:00:00")
    s.runUntil("12:30:00")

    // Hour 10 is asked for at 11:05:00 (not out yet: 11:05:03), then again a minute later.
    assertEquals(
      s.finished.toList,
      List(label("09:00:00") -> at("10:20:00"), label("10:00:00") -> at("11:06:00"), label("11:00:00") -> at("12:06:00"))
    )
    assertEquals(
      s.sink.events.map(_.id).toList,
      List("2026-12-09-9-early", "2026-12-09-9-late", "2026-12-09-10-early", "2026-12-09-10-late", "2026-12-09-11-early", "2026-12-09-11-late")
    )
    // Nothing is asked for before it is due: hour 10 at 11:05 and 11:06 only, hour 11 at 12:05 and 12:06.
    assertEquals(s.gh.requests.toList, List(label("09:00:00"), label("10:00:00"), label("10:00:00"), label("11:00:00"), label("11:00:00")))
    // The files are kept in dataDir for the nightly baselines.
    assert(Files.isRegularFile(dir.resolve("2026-12-09-10.json.gz")))
  }

  dataDir.test("status: next file expected at hour end + 5 min, delayed only from 30 min past that, cleared by the file") { dir =>
    val s = new Setup(dir, "10:20:00")
    publishOnTime(s.gh, "09:00:00")
    s.gh.publish(label("10:00:00"), at("11:50:00"), lines(at("10:00:00"))) // 45 minutes late
    s.runUntil("12:00:00")

    val forHour10 = s.sink.waitings.filter(_.file == label("10:00:00"))
    assert(forHour10.nonEmpty)
    assert(forHour10.forall(_.expectedAt == at("11:05:00")), forHour10.map(_.expectedAt).distinct.toString)
    // Waiting is reported at least once a minute until the file arrives.
    assert(forHour10.map(_.at).zip(forHour10.map(_.at).tail).forall { case (a, b) => b.getEpochSecond - a.getEpochSecond <= 60 })
    assertEquals(forHour10.filter(_.delayed).map(_.at).headOption, Some(at("11:35:00")))
    assert(forHour10.filter(w => w.at.isBefore(at("11:35:00"))).forall(!_.delayed))
    assert(forHour10.filter(w => !w.at.isBefore(at("11:35:00"))).forall(_.delayed))

    assertEquals(s.finished.last, label("10:00:00") -> at("11:50:00"))
    // Right after hour 10 is sent, the status moves on to hour 11: due at 12:05, not delayed.
    val after = s.sink.waitings.filter(w => !w.at.isBefore(at("11:50:00")))
    assert(after.nonEmpty)
    assert(after.forall(w => w.file == label("11:00:00") && w.expectedAt == at("12:05:00") && !w.delayed), after.toString)
  }

  dataDir.test("an hour that never arrives is skipped once a later hour is out, without blocking later hours") { dir =>
    val s = new Setup(dir, "10:20:00")
    publishOnTime(s.gh, "09:00:00", "11:00:00", "12:00:00") // hour 10 is never published
    s.runUntil("13:30:00")

    assertEquals(
      s.finished.toList,
      List(label("09:00:00") -> at("10:20:00"), label("11:00:00") -> at("12:06:00"), label("12:00:00") -> at("13:06:00"))
    )
    assert(!s.sink.events.exists(_.id.startsWith("2026-12-09-10-")))
    // Until it is skipped, hour 10 is reported as delayed from 11:35.
    assert(s.sink.waitings.exists(w => w.file == label("10:00:00") && w.delayed))
  }

  dataDir.test("two missing hours in a row are skipped together") { dir =>
    val s = new Setup(dir, "10:20:00")
    publishOnTime(s.gh, "09:00:00", "12:00:00") // hours 10 and 11 never arrive
    s.runUntil("13:30:00")
    assertEquals(s.finished.map(_._1).toList, List(label("09:00:00"), label("12:00:00")))
  }

  dataDir.test("after a restart: resumes after the last hour sent and catches up without waiting") { dir =>
    val s = new Setup(dir, "14:20:00", resumeAfter = Some(label("09:00:00")))
    publishOnTime(s.gh, "09:00:00", "10:00:00", "11:00:00", "12:00:00", "13:00:00")
    s.runUntilFiles(4)

    assertEquals(s.finished.map(_._1).toList, List("10", "11", "12", "13").map(h => label(s"$h:00:00")))
    assert(s.finished.forall(_._2 == at("14:20:00")), "catching up must not sleep")
    assert(!s.gh.requests.contains(label("09:00:00")), "the hour already sent is not sent again")
  }

  dataDir.test("a last hour older than 24 h, or a replay's, is not resumed from: starts with the hour that ended last") { dir =>
    for (old <- Seq("2026-12-08-9", "2025-03-12-23", "not-an-hour")) {
      val s = new Setup(dir, "14:20:00", resumeAfter = Some(old))
      assertEquals(s.source.firstHour(), at("13:00:00"), old)
    }
  }

  dataDir.test("a damaged download is deleted and downloaded again") { dir =>
    val s = new Setup(dir, "10:20:00")
    publishOnTime(s.gh, "09:00:00")
    s.gh.damagedOnce += label("09:00:00")
    s.runUntilFiles(1)

    assertEquals(s.finished.toList, List(label("09:00:00") -> at("10:21:00")))
    assertEquals(s.gh.requests.toList, List(label("09:00:00"), label("09:00:00")))
    assertEquals(s.sink.events.size, 2)
  }

  dataDir.test("a failed download is tried again every minute") { dir =>
    val s = new Setup(dir, "10:20:00")
    publishOnTime(s.gh, "09:00:00")
    s.gh.failures = 2
    s.runUntilFiles(1)
    assertEquals(s.finished.toList, List(label("09:00:00") -> at("10:22:00")))
  }

  dataDir.test("a file already in dataDir is used without downloading; leftover temporary downloads are removed") { dir =>
    TestFiles.writeGz(dir.resolve("2026-12-09-9.json.gz"), lines(at("09:00:00")))
    val leftover = Files.createFile(dir.resolve(".2026-12-09-8.12345.download"))
    val s        = new Setup(dir, "10:20:00")
    s.runUntilFiles(1)

    assertEquals(s.finished.toList, List(label("09:00:00") -> at("10:20:00")))
    assert(s.gh.requests.isEmpty)
    assert(!Files.exists(leftover))
  }

  test("hour names follow GH Archive: no leading zero, and back") {
    assertEquals(HourFile.labelOf(Instant.parse("2026-12-09T05:00:00Z")), "2026-12-09-5")
    assertEquals(HourFile.labelOf(Instant.parse("2026-12-09T23:00:00Z")), "2026-12-09-23")
    assertEquals(HourFile.hourStartOf("2026-12-09-5"), Some(Instant.parse("2026-12-09T05:00:00Z")))
    assertEquals(HourFile.hourStartOf("2026-12-09-24"), None)
    assertEquals(HourFile.hourStartOf("2026-12-09"), None)
  }
}
