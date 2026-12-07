package starstorm.batch.baselines

import java.nio.file.{Files, Path, Paths}
import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.temporal.ChronoUnit
import java.util.{Date, Locale}
import java.util.concurrent.TimeUnit

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.MongoClients
import com.mongodb.client.model.Filters
import org.apache.spark.sql.Dataset
import org.apache.spark.sql.functions.desc
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.model.{BaselineDoc, SourceName}
import starstorm.common.mongo.Collections
import starstorm.streaming.windows.WindowsJob

/** F7 baselines batch job (STA-9; ERD §6.1, §6.2; FR-006): GH Archive files of the 2 days before the
  * processed day → each repo's mean and standard deviation of attention per 5-minute window → MongoDB
  * `baselines`, which Q2's spike rule loads once at start.
  *
  * {{{
  *   sbt "batch/runMain starstorm.batch.baselines.BaselinesJob"               from the repo root, against localhost
  *   sbt "batch/runMain starstorm.batch.baselines.BaselinesJob 2025-03-12"   another processed day
  *   docker compose --profile batch run --rm batch-baselines                 in Docker (spark-submit)
  * }}}
  *
  * The processed day is the first argument, or else `starstorm.replay.date` in replay mode (so 10–11 March
  * for the 12 March replay) and today (UTC) in live mode. Files are read from `starstorm.replay.dataDir`.
  *
  * Run it before the replay starts. Rerunning replaces every document and deletes the baselines of an
  * earlier run that this run did not write (a repo with no attention in the new days has no baseline).
  */
object BaselinesJob {

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val config        = StarStormConfig.load()
    val processedDay  = args.headOption.map(LocalDate.parse).getOrElse(defaultProcessedDay(config))
    val days          = BaselineDays.before(processedDay)
    val windowMinutes = config.streaming.windowMinutes
    require(60 % windowMinutes == 0, s"starstorm.streaming.windowMinutes must divide an hour, was $windowMinutes")

    val files = presentFiles(days, Paths.get(config.replay.dataDir))
    // Only the hours that were read count as windows: a missing hour is unknown, not a quiet hour.
    val windows = files.size.toLong * (60 / windowMinutes)

    val spark = WindowsJob.session("batch-baselines")
    try {
      val started    = System.nanoTime()
      val computedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS) // BSON dates keep milliseconds
      log.info(
        s"Baselines for processed day $processedDay from ${days.labels.mkString(", ")}: " +
          s"${files.size} hour files, $windows windows of $windowMinutes minutes"
      )

      val docs = Baselines
        .compute(GhArchive.read(spark, files.map(_.toString)), days, windowMinutes, windows, computedAt)
        .persist()
      try {
        val repos = docs.count()
        write(docs, config)
        val stale = deleteOlderThan(computedAt, config)
        log.info(
          "Wrote %,d baselines to %s (deleted %,d from earlier runs) in %.1f s"
            .formatLocal(Locale.ROOT, repos, Collections.Baselines, stale, (System.nanoTime() - started) / 1e9)
        )
        logHighest(docs)
      } finally docs.unpersist()
    } finally spark.stop()
  }

  /** `starstorm.replay.date` in replay mode; today in UTC in live mode, so the job run each night uses the
    * 2 days just ended.
    */
  def defaultProcessedDay(config: StarStormConfig): LocalDate =
    if (config.source == SourceName.Live) LocalDate.now(ZoneOffset.UTC) else LocalDate.parse(config.replay.date)

  /** The hour files of `days` that exist. Missing hours are logged (live mode can lose an hour, R13); with
    * none at all the job stops, since every repo would get no baseline.
    */
  private def presentFiles(days: BaselineDays, dataDir: Path): Seq[Path] = {
    val (present, missing) = days.hourFiles(dataDir).partition(p => Files.isRegularFile(p))
    if (missing.nonEmpty)
      log.warn(s"${missing.size} hour files missing, left out of the baseline: ${missing.map(_.getFileName).mkString(", ")}")
    require(
      present.nonEmpty,
      s"No GH Archive files for ${days.labels.mkString(" and ")} in ${dataDir.toAbsolutePath}. " +
        s"Download them with: scripts/download-data.sh ${days.labels.mkString(" ")}"
    )
    present
  }

  /** Replaces each repo's document by `_id`. */
  private def write(docs: Dataset[BaselineDoc], config: StarStormConfig): Unit =
    docs
      .toDF()
      .write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", config.mongo.uri)
      .option("database", config.mongo.database)
      .option("collection", Collections.Baselines)
      .option("operationType", "replace")
      .option("upsertDocument", "true")
      .save()

  /** Deletes the documents of earlier runs that this run did not replace. Returns how many. */
  private def deleteOlderThan(computedAt: Instant, config: StarStormConfig): Long = {
    val mongo = MongoClients.create(
      MongoClientSettings
        .builder()
        .applyConnectionString(new ConnectionString(config.mongo.uri))
        .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
        .build()
    )
    try
      mongo
        .getDatabase(config.mongo.database)
        .getCollection(Collections.Baselines)
        .deleteMany(Filters.lt("computedAt", Date.from(computedAt)))
        .getDeletedCount
    finally mongo.close()
  }

  /** The 10 highest baselines, for a quick look in the log: always-popular repos should be here. Numbers
    * use Locale.ROOT so they print as ASCII digits on any machine (an Arabic Windows locale gives
    * Arabic-Indic digits, which a console may not show).
    */
  private def logHighest(docs: Dataset[BaselineDoc]): Unit = {
    val top = docs.orderBy(desc("meanAttention")).limit(10).collect()
    log.info(
      "Highest baselines (mean +/- stddev per window):\n" +
        top
          .map(d => "  %-50s %8.2f +/- %.2f".formatLocal(Locale.ROOT, d._id, d.meanAttention, d.stddevAttention))
          .mkString("\n")
    )
  }
}
