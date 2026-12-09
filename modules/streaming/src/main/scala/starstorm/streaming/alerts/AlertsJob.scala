package starstorm.streaming.alerts

import java.nio.file.Paths

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.{DataFrame, Dataset, Encoders, SparkSession}
import org.apache.spark.sql.functions.{col, from_json}
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.kafka.Topics
import starstorm.common.model.{GhEvent, RepoWindow, SpikeRuleName}
import starstorm.common.mongo.Collections
import starstorm.streaming.windows.{EventStream, WindowsJob}

/** Q2, spike alerts (F4; ERD §6.1, R4; FR-005; US2) with the suspicious badge (F11; R11, FR-013, US4):
  * `repo-windows` (Q1's final per-repo windows) and the stars of `github-events` → spike rule, alert
  * episodes and star-farm share → MongoDB `alerts`, Kafka `trend-alerts` and `repos-to-enrich`.
  *
  * {{{
  *   sbt "streaming/runMain starstorm.streaming.alerts.AlertsJob"   from the repo root, against localhost
  *   docker compose --profile pipeline up -d q2-alerts              in Docker (spark-submit)
  * }}}
  *
  * Start it after the baselines batch has filled `baselines` (with `spike.rule = baseline`); the baselines
  * are loaded once, at start. One streaming query, `q2-alerts`, with its checkpoint under
  * `starstorm.streaming.checkpointDir`, so a restart resumes with every open alert (FR-016).
  */
object AlertsJob {

  private val log = LoggerFactory.getLogger(getClass)

  /** How far Q2's watermark lags the latest window end it has read. Q1 writes all windows that became final
    * in one of its micro-batches together: at most `maxRecordsPerBatch` events, about 20 minutes of GitHub
    * time. If Q2 reads such a write half done, the rest is at most 20 minutes behind, so it isn't dropped
    * as late and no alert is closed too early. The cost: a repo that goes silent is closed 20 minutes of
    * event time after its last quiet window, not at once. A repo that keeps quiet rows coming closes at once.
    */
  val WatermarkMinutes = 20

  def main(args: Array[String]): Unit = {
    val config = StarStormConfig.load()
    val spark  = WindowsJob.session("q2-alerts")
    try {
      val rule     = SpikeRule.fromConfig(config.spike, loadBaselines(spark, config))
      val episodes = Episodes(rule, config.streaming.windowMinutes, config.spike.closeAfterQuietWindows, config.starFarm)
      val sink       = new AlertsSink(config)
      val checkpoint = Paths.get(config.streaming.checkpointDir).resolve("q2-alerts")

      val write: (Dataset[AlertUpdate], Long) => Unit = sink.write
      val query = episodes
        .changes(read(spark, config.kafka.bootstrapServers), readEvents(spark, config.kafka.bootstrapServers), WatermarkMinutes)
        .writeStream
        .queryName("q2-alerts")
        .outputMode("update")
        .option("checkpointLocation", checkpoint.toString)
        .foreachBatch(write)
        .start()
      log.info(
        s"Q2 running: rule ${rule.name} (${describe(config)}), closing after ${config.spike.closeAfterQuietWindows} " +
          s"quiet windows, star farms at ${config.starFarm.minStarsPerHour} stars/hour, suspicious above " +
          s"${config.starFarm.suspiciousShare} share, $WatermarkMinutes-minute watermark, checkpoint in ${checkpoint.toAbsolutePath}"
      )
      query.awaitTermination()
    } finally spark.stop()
  }

  /** `repo-windows` as a stream of [[RepoWindow]], from the earliest offset when there is no checkpoint yet.
    *
    * No `maxOffsetsPerTrigger`: Spark would then split each batch across the 6 partitions by offsets, so
    * one partition could run windows ahead of another and push the watermark past rows not read yet.
    * Rows are small (about 270k for a whole day), so reading everything available is fine.
    */
  def read(spark: SparkSession, bootstrapServers: String): Dataset[RepoWindow] =
    parse(
      spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrapServers)
        .option("subscribe", Topics.RepoWindows.name)
        .option("startingOffsets", "earliest")
        .load()
    )

  /** `github-events` for the star-farm check (F11), from the earliest offset when there is no checkpoint yet.
    *
    * No `maxOffsetsPerTrigger` either, unlike Q1: a window is checked against the stars read so far, so the
    * stars must never fall behind the windows. They are ahead in practice (Q1 holds each window about 20
    * minutes). Only the star events are kept ([[Episodes.changes]]), a few percent of all events.
    */
  def readEvents(spark: SparkSession, bootstrapServers: String): Dataset[GhEvent] =
    EventStream.parse(
      spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrapServers)
        .option("subscribe", Topics.GithubEvents.name)
        .option("startingOffsets", "earliest")
        .load()
    )

  /** Kafka records (a `value` column) to rows. Records without repo, window or attention are dropped. */
  def parse(kafkaRecords: DataFrame): Dataset[RepoWindow] = {
    import kafkaRecords.sparkSession.implicits._
    kafkaRecords
      .select(from_json(col("value").cast("string"), Encoders.product[RepoWindow].schema).as("w"))
      .select("w.*")
      .where(Seq("repo", "windowStart", "windowEnd", "attention").map(c => col(c).isNotNull).reduce(_ && _))
      .as[RepoWindow]
  }

  /** Every repo's mean attention per window from `baselines`, broadcast once to the tasks (ERD §6.4).
    * An empty collection stops the job: under the baseline rule every repo would count as new and alert
    * at 10, so run the baselines batch first.
    */
  def loadBaselines(spark: SparkSession, config: StarStormConfig): Broadcast[Map[String, Double]] = {
    import spark.implicits._
    val rows = spark.read
      .format("mongodb")
      .option("connection.uri", config.mongo.uri)
      .option("database", config.mongo.database)
      .option("collection", Collections.Baselines)
      .load()
    require(
      rows.columns.contains("meanAttention"),
      s"No baselines in ${config.mongo.database}.${Collections.Baselines}. Run the baselines batch first: " +
        "docker compose --profile batch run --rm batch-baselines"
    )
    val baselines = rows.select(col("_id"), col("meanAttention")).as[(String, Double)].collect().toMap
    val days      = rows.select("days").distinct().collect().map(_.getSeq[String](0).mkString(" and ")).mkString("; ")
    log.info(s"Loaded ${baselines.size} baselines (days: $days)")
    spark.sparkContext.broadcast(baselines)
  }

  private def describe(config: StarStormConfig): String = {
    val s = config.spike
    if (s.rule == SpikeRuleName.Fixed) s"attention >= ${s.fixedMinScore}"
    else s"attention >= ${s.ratio} x baseline and >= ${s.minScore}"
  }
}
