package starstorm.streaming.alerts

import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.functions.{col, lit, struct, to_json}
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.kafka.{Json, Topics}
import starstorm.common.model.{AlertChangeKind, EnrichReason}
import starstorm.common.mongo.Collections

/** Writes each Q2 micro-batch of alert changes ([[Episodes.changes]]):
  *
  *  1. `alerts` (MongoDB): each alert's latest state with its star-farm share, Q2's fields only ($set with
  *     upsert), so the LLM explainer's `category`, `reason` and `explainedAt` stay
  *  1. `trend-alerts` (Kafka): every change, in order per repo, for the LLM explainer
  *  1. `repos-to-enrich` (Kafka): each newly opened alert's repo, reason `alert` (STA-18 item 4)
  *
  * Restart-safe (FR-016, N3): a micro-batch replayed after a crash writes the same `alerts` documents again
  * (deterministic `_id`). Kafka gets at-least-once delivery: a replayed batch can send a change twice.
  *
  * Runs on the driver; nothing here is sent to Spark tasks.
  */
final class AlertsSink(config: StarStormConfig) {

  private val log = LoggerFactory.getLogger(getClass)

  def write(batch: Dataset[AlertUpdate], batchId: Long): Unit = {
    batch.persist()
    try {
      val changes = batch.select("change.*") // the AlertChange contract, without the star-farm share
      val counts  = changes.groupBy("change").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
      if (counts.nonEmpty) {
        writeAlerts(batch)
        publish(changes, Topics.TrendAlerts.name)
        publish(enrichRequests(changes), Topics.ReposToEnrich.name)
        log.info(
          s"Batch $batchId: ${counts.getOrElse(AlertChangeKind.Opened, 0L)} opened, " +
            s"${counts.getOrElse(AlertChangeKind.Updated, 0L)} updated, ${counts.getOrElse(AlertChangeKind.Closed, 0L)} closed"
        )
      }
    } finally batch.unpersist()
  }

  /** The latest change per alert (changes of one alert have strictly increasing `windowEnd`). */
  private def writeAlerts(batch: Dataset[AlertUpdate]): Unit = {
    import batch.sparkSession.implicits._
    val latest = batch
      .groupByKey(_.change.alertId)
      .reduceGroups((a, b) => if (b.change.windowEnd.isAfter(a.change.windowEnd)) b else a)
      .map(_._2)
    latest
      .map(Episodes.toDoc)
      .toDF()
      .write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", config.mongo.uri)
      .option("database", config.mongo.database)
      .option("collection", Collections.Alerts)
      .option("operationType", "update")
      .option("upsertDocument", "true")
      .save()
  }

  /** `RepoToEnrich` requests for the alerts opened in this batch. */
  private def enrichRequests(changes: DataFrame): DataFrame =
    changes
      .where(col("change") === AlertChangeKind.Opened)
      .select(col("repo"), lit(EnrichReason.Alert).as("reason"), col("windowEnd").as("at"))

  /** Key = repo, value = the contract JSON (contracts.md, conventions 7 and 8). */
  private def publish(rows: DataFrame, topic: String): Unit =
    rows
      .select(col("repo").as("key"), to_json(struct(rows.columns.map(col): _*), Json.SparkOptions).as("value"))
      .write
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafka.bootstrapServers)
      .option("topic", topic)
      .save()
}
