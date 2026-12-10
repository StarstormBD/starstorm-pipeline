package starstorm.batch.eval

import java.nio.file.{Files, Path, Paths}
import java.time.{LocalDate, ZoneOffset}
import java.util.Locale

import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.functions.{col, lit}
import org.slf4j.LoggerFactory

import starstorm.batch.baselines.GhArchive
import starstorm.common.config.StarStormConfig
import starstorm.common.model.GhEvent
import starstorm.streaming.windows.EventStream

/** What every [[Experiment]] gets: Spark, the config and the processed day's events (ERD §6.2: "the streamed
  * day's events"). The events are read the first time an experiment asks for them, then kept in Spark's
  * cache (memory, spilling to disk when it is full), so reading the 24 hour files is done once and counted
  * in no experiment's time.
  *
  * Lives on the driver only: code inside Spark tasks must not capture it.
  *
  * @param day       the processed day, e.g. 12 March 2025 for the test replay; stored as `dataset`
  * @param readDay   every event of the processed day as read from GH Archive (bots and repeats included)
  */
final class EvalContext(val spark: SparkSession, val config: StarStormConfig, val day: LocalDate, readDay: => Dataset[GhEvent]) {

  private val log = LoggerFactory.getLogger(getClass)

  /** `eval_runs.dataset`, e.g. "2025-03-12". */
  val dataset: String = day.toString

  /** The day's events as GH Archive has them: bots and repeated event ids included. Cached. */
  lazy val rawEvents: Dataset[GhEvent] = cached("raw", thisDay)

  /** The day's events after Q1's cleaning ([[EventStream.clean]]): no bots, each event id once. What Q1, Q2
    * and Q3 count, so most experiments start here. Cached.
    */
  lazy val events: Dataset[GhEvent] = cached("cleaned", EventStream.clean(thisDay, watermarkMinutes = 0))

  /** The value kept under `key`, computing it the first time (e.g. in [[Experiment.prepare]]). Lets an
    * experiment keep what it prepared with the day it belongs to; [[release]] drops it.
    */
  def memo[A](key: String)(compute: => A): A = synchronized {
    memos.getOrElseUpdate(key, compute).asInstanceOf[A]
  }

  /** Frees the cached events and the [[memo]] values. */
  def release(): Unit = synchronized {
    loaded.foreach(_.unpersist())
    loaded = Nil
    memos.clear()
  }

  private var loaded: List[Dataset[GhEvent]] = Nil
  private val memos                          = scala.collection.mutable.Map.empty[String, Any]

  /** Only events with a time inside the day (UTC): an hour file can hold a few from just before or after it. */
  private lazy val thisDay: Dataset[GhEvent] = {
    val from  = day.atStartOfDay(ZoneOffset.UTC).toInstant
    val until = day.plusDays(1).atStartOfDay(ZoneOffset.UTC).toInstant
    readDay.where(col("createdAt") >= lit(from) && col("createdAt") < lit(until))
  }

  private def cached(name: String, ds: Dataset[GhEvent]): Dataset[GhEvent] = synchronized {
    val started = System.nanoTime()
    val result  = ds.persist()
    loaded = result :: loaded
    val n = result.count()
    log.info("Loaded %,d %s events of %s in %.1f s".formatLocal(Locale.ROOT, n, name, dataset, (System.nanoTime() - started) / 1e9))
    result
  }
}

object EvalContext {

  private val log = LoggerFactory.getLogger(getClass)

  /** The context for `day`, reading its 24 GH Archive hour files from `starstorm.replay.dataDir`. */
  def forDay(spark: SparkSession, config: StarStormConfig, day: LocalDate): EvalContext =
    new EvalContext(spark, config, day, GhArchive.read(spark, presentFiles(day, Paths.get(config.replay.dataDir)).map(_.toString)))

  /** The hour files of `day` (`data/2025-03-12-0.json.gz` … `-23`). Missing ones are logged; with none the
    * run stops, since every experiment would compare empty answers.
    */
  def presentFiles(day: LocalDate, dataDir: Path): Seq[Path] = {
    val (present, missing) = (0 until 24).map(h => dataDir.resolve(s"$day-$h.json.gz")).partition(p => Files.isRegularFile(p))
    if (missing.nonEmpty)
      log.warn(s"${missing.size} hour files of $day missing, left out of the accuracy runs: ${missing.map(_.getFileName).mkString(", ")}")
    require(
      present.nonEmpty,
      s"No GH Archive files for $day in ${dataDir.toAbsolutePath}. Download them with: scripts/download-data.sh $day"
    )
    present
  }
}
