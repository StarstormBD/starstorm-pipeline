package starstorm.producer

import java.nio.file.{Files, Path}
import java.time.LocalDate

import starstorm.producer.source.{HourFile, ReplaySource}

/** US8 scenario 2 as a test: at speed S, each GitHub hour takes 60 / S minutes, in event-time order. */
class ReplaySourceSpec extends munit.FunSuite {

  private val day = LocalDate.parse("2025-03-12")

  /** 24 hour files, each with two events written out of order: hh:30:00 first, then hh:00:10. */
  private val dataDir = FunFixture[Path](
    setup = _ => {
      val dir = Files.createTempDirectory("replay")
      for (hour <- 0 until 24) {
        val start = day.atStartOfDay(java.time.ZoneOffset.UTC).toInstant.plusSeconds(hour * 3600L)
        TestFiles.writeGz(
          HourFile.path(dir, day, hour),
          Seq(TestFiles.rawEvent(s"$hour-late", start.plusSeconds(1800)), TestFiles.rawEvent(s"$hour-early", start.plusSeconds(10)))
        )
      }
      dir
    },
    teardown = dir => Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
  )

  dataDir.test("at 50x every hour takes 72 s, events arrive in time order, files in order") { dir =>
    val clock = new FakeClock
    val sink  = new RecordingSink(clock)
    new ReplaySource(day, 50, dir, clock).run(sink)

    val times = sink.events.map(_.createdAt)
    assertEquals(sink.events.size, 48)
    assert(times.zip(times.tail).forall { case (a, b) => !b.isBefore(a) }, "events out of time order")
    assertEquals(sink.events.take(2).map(_.id).toList, List("0-early", "0-late"))

    assertEquals(sink.files.map(_._1).toList, (0 until 24).map(h => s"2025-03-12-$h").toList)
    // Hour H is finished exactly (H + 1) × 72 s after the start.
    sink.files.zipWithIndex.foreach { case ((file, finishedAt), hour) =>
      assertEquals(finishedAt, (hour + 1) * 72L * 1000000000L, file)
    }
  }

  dataDir.test("at 1x a GitHub hour takes 60 minutes") { dir =>
    val clock = new FakeClock
    val sink  = new RecordingSink(clock)
    new ReplaySource(day, 1, dir, clock).run(sink)
    assertEquals(sink.files.head._2, 3600L * 1000000000L)
    assertEquals(sink.files.last._2, 24L * 3600L * 1000000000L)
  }

  dataDir.test("a missing hour file stops the replay before anything is sent") { dir =>
    Files.delete(HourFile.path(dir, day, 7))
    val sink  = new RecordingSink(new FakeClock)
    val error = intercept[IllegalStateException](new ReplaySource(day, 50, dir, new FakeClock).run(sink))
    assert(error.getMessage.contains("2025-03-12-7.json.gz"), error.getMessage)
    assert(error.getMessage.contains("download-data.sh"), error.getMessage)
    assert(sink.events.isEmpty)
  }
}
