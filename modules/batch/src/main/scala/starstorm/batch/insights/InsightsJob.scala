package starstorm.batch.insights

import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDate, ZoneOffset}
import java.util.Locale

import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.sql.{DataFrame, Encoder, Encoders, SparkSession}
import org.slf4j.LoggerFactory

import starstorm.common.config.{MongoConfig, StarStormConfig}
import starstorm.common.model._
import starstorm.common.mongo.{Collections, Ids}
import starstorm.streaming.windows.WindowsJob

import InsightQueries.Views

/** F7 day insights (STA-14; US7, FR-009, ERD §6.2): Spark SQL ([[InsightQueries]]) over what the pipeline stored in
  * MongoDB for one UTC day → one `insights` document per query, for the report and the Insights page.
  *
  * {{{
  *   sbt "batch/runMain starstorm.batch.insights.InsightsJob"               from the repo root, against localhost
  *   sbt "batch/runMain starstorm.batch.insights.InsightsJob 2025-03-12"   another day
  *   docker compose --profile batch run --rm batch-insights                in Docker (spark-submit)
  *   sbt "batch/runMain starstorm.batch.insights.InsightCharts"            then the charts
  * }}}
  *
  * Run it after the replay, and again once the explainer has finished: a rerun replaces the day's documents. In
  * live mode `scripts/live-insights.sh` runs it every hour.
  */
object InsightsJob {

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val config = StarStormConfig.load()
    val day    = args.headOption.map(LocalDate.parse).getOrElse(defaultDay(config, Instant.now()))
    val spark  = WindowsJob.session("batch-insights")
    try run(spark, config.mongo, day, Instant.now())
    finally spark.stop()
  }

  /** `starstorm.replay.date` in replay mode. In live mode the day it was 2 hours ago: a live hour arrives an hour
    * late and its last windows close with the next one, so the runs up to 01:59 UTC complete the day before.
    */
  def defaultDay(config: StarStormConfig, now: Instant): LocalDate =
    if (config.source == SourceName.Live) now.minus(2, ChronoUnit.HOURS).atZone(ZoneOffset.UTC).toLocalDate
    else LocalDate.parse(config.replay.date)

  /** Computes and stores the insights of `day`. Returns the queries stored: all four, or three for a day with no
    * archived Trending pages.
    */
  def run(spark: SparkSession, mongo: MongoConfig, day: LocalDate, now: Instant): Seq[String] = {
    val started    = System.nanoTime()
    val range      = DayRange.of(day)
    val computedAt = now.truncatedTo(ChronoUnit.MILLIS) // BSON dates keep milliseconds
    import spark.implicits._

    read(spark, mongo, Collections.Windows, WindowColumns).createOrReplaceTempView(Views.Windows)
    read(spark, mongo, Collections.RepoWindows, RepoWindowColumns).createOrReplaceTempView(Views.RepoWindows)
    read(spark, mongo, Collections.Alerts, AlertColumns).createOrReplaceTempView(Views.Alerts)

    def store[R](query: String, rows: Seq[R])(implicit e: Encoder[InsightDoc[R]]): String = {
      write(spark, mongo, InsightDoc(Ids.insight(query, range.from, range.to), query, range.from, range.to, computedAt, rows))
      log.info(s"$query: ${rows.size} rows")
      query
    }

    val hours = InsightQueries.peakHours(spark, range)
    require(
      hours.nonEmpty,
      s"No windows of $day in ${mongo.database}.${Collections.Windows}. Run the pipeline for that day first."
    )
    val windows = hours.map(h => h.hour -> h.windows).distinct.map(_._2).sum
    log.info(s"Insights of $day from $windows windows (288 in a full day)")
    val peakHours = store(InsightQuery.PeakHours, hours)

    val durations = store(InsightQuery.TrendDuration, InsightQueries.trendDurations(spark, range))
    val active    = InsightQueries.activeAlerts(spark, range)
    if (active > 0) log.info(s"${InsightQuery.TrendDuration}: $active alerts are still active, left out")

    val counts     = InsightQueries.topCategories(spark, range)
    val categories = store(InsightQuery.TopCategories, counts)
    counts.find(_.category == CategoryCountRow.Unexplained).foreach { c =>
      log.info(s"${InsightQuery.TopCategories}: ${c.alerts} of ${counts.map(_.alerts).sum} alerts have no LLM category")
    }

    val trending = TrendingPages.load(spark, day) match {
      case Some(pages) =>
        pages.createOrReplaceTempView(Views.TrendingSnapshots)
        Some(store(InsightQuery.TrendingLead, InsightQueries.trendingLead(spark, range)))
      case None =>
        log.warn(s"${InsightQuery.TrendingLead}: no archived Trending pages for $day, skipped (scripts/download-trending.sh)")
        None
    }

    val stored = Seq(peakHours, durations, categories) ++ trending
    log.info(
      "Wrote %d insights of %s to %s in %.1f s"
        .formatLocal(Locale.ROOT, stored.size, day, Collections.Insights, (System.nanoTime() - started) / 1e9)
    )
    stored
  }

  // Explicit schemas, only the columns the queries use: Spark then neither samples the collection to guess types nor
  // fails on a field nobody has written yet (`category` before the explainer's first answer, an empty `alerts`).
  private val WindowColumns     = pick(Encoders.product[WindowDoc].schema, "windowStart", "eventsByType")
  private val RepoWindowColumns = pick(Encoders.product[RepoWindowDoc].schema, "repo", "windowStart", "attention")
  private val AlertColumns =
    pick(Encoders.product[AlertDoc].schema, "_id", "repo", "status", "start", "end", "durationMinutes")
      .add(StructField("category", StringType)) // AlertExplanation

  private def pick(schema: StructType, names: String*): StructType =
    StructType(names.map(n => schema(n).copy(nullable = true)))

  private def read(spark: SparkSession, mongo: MongoConfig, collection: String, schema: StructType): DataFrame =
    spark.read
      .format("mongodb")
      .schema(schema)
      .option("connection.uri", mongo.uri)
      .option("database", mongo.database)
      .option("collection", collection)
      .load()

  /** Replaces the document by `_id`. Empty optional fields are left out (contracts.md, convention 6). */
  private def write[R](spark: SparkSession, mongo: MongoConfig, doc: InsightDoc[R])(implicit e: Encoder[InsightDoc[R]]): Unit =
    spark
      .createDataset(Seq(doc))
      .write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", mongo.uri)
      .option("database", mongo.database)
      .option("collection", Collections.Insights)
      .option("operationType", "replace")
      .option("upsertDocument", "true")
      .option("ignoreNullValues", "true")
      .save()
}
