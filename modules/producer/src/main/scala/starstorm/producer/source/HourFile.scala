package starstorm.producer.source

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.LocalDate
import java.util.zip.GZIPInputStream

import scala.collection.mutable.ArrayBuffer

import org.slf4j.LoggerFactory

import starstorm.common.model.GhEvent
import starstorm.producer.Trim

/** One GH Archive hour, trimmed and sorted by event time.
  *
  * @param file         the hour's name without extension, e.g. "2025-03-12-15"
  * @param events       every event of the hour, sorted by `createdAt`
  * @param skippedLines lines that could not be read as an event (logged)
  */
final case class LoadedHour(file: String, events: Vector[GhEvent], skippedLines: Int)

/** Reading GH Archive hour files: `data/2025-03-12-0.json.gz` … `data/2025-03-12-23.json.gz`. */
object HourFile {

  private val log = LoggerFactory.getLogger(getClass)

  /** The hour's name, as on data.gharchive.org: no leading zero on the hour, e.g. "2025-03-12-0". */
  def label(date: LocalDate, hour: Int): String = s"$date-$hour"

  /** The file name, e.g. "2025-03-12-0.json.gz" (the same names as scripts/download-data.sh). */
  def fileName(date: LocalDate, hour: Int): String = s"${label(date, hour)}.json.gz"

  def path(dataDir: Path, date: LocalDate, hour: Int): Path = dataDir.resolve(fileName(date, hour))

  /** Reads one hour file, trims every line to a [[GhEvent]] and sorts the events by event time.
    *
    * The whole hour is loaded before sorting because GH Archive lines are not in time order: in
    * 2025-03-12-15, 4,609 lines come after a later event, some by up to 58 minutes. Every event of a
    * file does belong to that file's hour, so sorting each hour on its own is enough.
    */
  def load(path: Path): LoadedHour = {
    val name    = path.getFileName.toString.stripSuffix(".json.gz")
    val events  = ArrayBuffer.empty[GhEvent]
    var skipped = 0
    var lineNo  = 0

    // gzip → text → lines, with 64 KB buffers (the files are ~100 MB compressed, ~740 MB of text).
    val reader = new BufferedReader(
      new InputStreamReader(new GZIPInputStream(Files.newInputStream(path), 1 << 16), StandardCharsets.UTF_8),
      1 << 16
    )
    try {
      var line = reader.readLine()
      while (line != null) {
        lineNo += 1
        if (line.nonEmpty) Trim.parse(line) match {
          case Right(event) => events += event
          case Left(reason) =>
            skipped += 1
            if (skipped <= 3) log.warn(s"$name line $lineNo skipped: $reason")
        }
        line = reader.readLine()
      }
    } finally reader.close()

    if (skipped > 3) log.warn(s"$name: $skipped lines skipped in total")

    // sortWith is a stable sort: events with the same second keep their order from the file.
    val sorted = events.sortWith((a, b) => a.createdAt.isBefore(b.createdAt)).toVector
    LoadedHour(name, sorted, skipped)
  }
}
