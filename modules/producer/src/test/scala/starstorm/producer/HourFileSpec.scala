package starstorm.producer

import java.nio.file.Files
import java.time.{Instant, LocalDate}

import starstorm.producer.source.HourFile

class HourFileSpec extends munit.FunSuite {

  private val tempDir = FunFixture[java.nio.file.Path](
    setup = _ => Files.createTempDirectory("hourfile"),
    teardown = dir => Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
  )

  private val day = LocalDate.parse("2025-03-12")

  test("file names have no leading zero on the hour, as on data.gharchive.org") {
    assertEquals(HourFile.fileName(day, 0), "2025-03-12-0.json.gz")
    assertEquals(HourFile.fileName(day, 15), "2025-03-12-15.json.gz")
    assertEquals(HourFile.label(day, 9), "2025-03-12-9")
  }

  tempDir.test("load sorts by event time, keeps file order for equal times, and counts bad lines") { dir =>
    val t = (s: String) => Instant.parse(s"2025-03-12T10:$s:00Z")
    val path = TestFiles.writeGz(
      dir.resolve("2025-03-12-10.json.gz"),
      Seq(
        TestFiles.rawEvent("a", t("05")),
        TestFiles.rawEvent("b", t("01")),
        "not json",
        TestFiles.rawEvent("c", t("05")),
        "",
        TestFiles.rawEvent("d", t("59"))
      )
    )
    val hour = HourFile.load(path)
    assertEquals(hour.file, "2025-03-12-10")
    assertEquals(hour.events.map(_.id), Vector("b", "a", "c", "d"))
    assertEquals(hour.skippedLines, 1)
  }
}
