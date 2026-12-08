package starstorm.batch.baselines

import java.nio.file.Path
import java.time.{Instant, LocalDate, ZoneOffset}

/** The days a baseline is computed from: the [[BaselineDays.Count]] days before the processed day
  * (ERD §6.1, FR-006). For the 12 March 2025 replay that is 10 and 11 March. The processed day itself is
  * never included, so a spike can't raise its own baseline.
  *
  * @param processedDay the day streamed (replay) or the current day (live)
  * @param days         the baseline days, oldest first
  */
final case class BaselineDays(processedDay: LocalDate, days: Seq[LocalDate]) {

  /** Start of the first baseline day (inclusive), in UTC. */
  def from: Instant = days.head.atStartOfDay(ZoneOffset.UTC).toInstant

  /** Start of the processed day (exclusive), in UTC: no event at or after it counts. */
  def until: Instant = processedDay.atStartOfDay(ZoneOffset.UTC).toInstant

  /** The days as stored in `baselines.days`, e.g. Seq("2025-03-10", "2025-03-11"). */
  def labels: Seq[String] = days.map(_.toString)

  /** Every GH Archive hour file of the baseline days, in time order, e.g. `data/2025-03-10-0.json.gz` …
    * `data/2025-03-11-23.json.gz` (the names of scripts/download-data.sh and data.gharchive.org).
    */
  def hourFiles(dataDir: Path): Seq[Path] =
    for {
      day  <- days
      hour <- 0 until 24
    } yield dataDir.resolve(s"$day-$hour.json.gz")
}

object BaselineDays {

  /** How many days before the processed day are used (ERD §6.1: "the 2 previous days"). */
  val Count = 2

  /** The [[Count]] days before `processedDay`. */
  def before(processedDay: LocalDate): BaselineDays =
    BaselineDays(processedDay, (Count to 1 by -1).map(n => processedDay.minusDays(n.toLong)))
}
