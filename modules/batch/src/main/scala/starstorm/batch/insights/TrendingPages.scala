package starstorm.batch.insights

import java.time.{Instant, LocalDate}

import scala.io.Source

import org.apache.spark.sql.{Dataset, Encoders, SparkSession}

/** GitHub's Trending page (all languages, "today") as archived at one moment.
  *
  * @param at     when the Wayback Machine saved the page
  * @param source the snapshot's address
  * @param repos  "owner/name", in page order
  */
final case class TrendingSnapshot(at: Instant, source: String, repos: Seq[String])

/** The archived Trending pages around a day, from the day before to the day after: `trending/<day>.jsonl` in this
  * module's resources, written by `scripts/download-trending.sh <day>` and committed, so a run needs no network.
  */
object TrendingPages {

  /** The snapshots for `day`, or None if there is no file for it (live mode: nothing to compare with). */
  def load(spark: SparkSession, day: LocalDate): Option[Dataset[TrendingSnapshot]] =
    Option(getClass.getResourceAsStream(s"/trending/$day.jsonl")).map { in =>
      val lines = try Source.fromInputStream(in, "UTF-8").getLines().filter(_.trim.nonEmpty).toList finally in.close()
      import spark.implicits._
      spark.read
        .schema(Encoders.product[TrendingSnapshot].schema)
        .option("mode", "FAILFAST") // a damaged line must stop the job, not become a snapshot without repos
        .json(spark.createDataset(lines))
        .as[TrendingSnapshot]
    }
}
