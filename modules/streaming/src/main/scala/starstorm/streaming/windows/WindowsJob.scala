package starstorm.streaming.windows

import java.nio.file.Paths

import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.config.Configurator
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.functions.{col, struct, to_json}
import org.apache.spark.sql.streaming.StreamingQuery
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.kafka.{Json, Topics}
import starstorm.common.model.RepoWindow

/** Q1, window counts (F2; ERD §6.1): `github-events` → clean → 5-minute event-time windows → MongoDB
  * `repo_windows`, `windows`, `repos` and Kafka `repo-windows`; new repos with a description →
  * `repos-to-enrich`.
  *
  * {{{
  *   sbt "streaming/runMain starstorm.streaming.windows.WindowsJob"   from the repo root, against localhost
  *   docker compose --profile pipeline up -d q1-windows               in Docker (spark-submit)
  * }}}
  *
  * Three streaming queries, each with its own checkpoint under `starstorm.streaming.checkpointDir`, so a
  * restart resumes where it stopped without losing or double-counting events (FR-016):
  *  - `q1-windows`:  per (repo, window) counts, written by [[WindowsSink]]; with them the window's totals
  *    and its exact and Count-Min top 10 (STA-16)
  *  - `q1-window-users`: distinct users per window across all repos, HyperLogLog++ and exact (STA-15).
  *    Its own query because it groups by window only, not by (window, repo)
  *  - `q1-new-repos`: [[WindowCounts.newRepoRequests]] straight to Kafka
  */
object WindowsJob {

  private val log = LoggerFactory.getLogger(getClass)

  /** State partitions of the stateful steps. Fixed in the checkpoint on the first start: changing it
    * later needs a new checkpoint folder.
    */
  val ShufflePartitions = 6

  def main(args: Array[String]): Unit = {
    val config = StarStormConfig.load()
    val spark  = session("q1-windows")
    val sink   = new WindowsSink(config)

    try {
      val events = EventStream.clean(
        EventStream.read(spark, config.kafka.bootstrapServers, config.streaming.maxRecordsPerBatch),
        config.streaming.watermarkMinutes
      )
      val checkpoints = Paths.get(config.streaming.checkpointDir)

      val windows = startWindows(
        WindowCounts.repoWindows(events, config.streaming.windowMinutes),
        sink,
        checkpoints.resolve("q1-windows").toString
      )
      val users = startWindowUsers(
        WindowCounts.windowUsers(events, config.streaming.windowMinutes, config.streaming.distinctUsersRsd),
        sink,
        checkpoints.resolve("q1-window-users").toString
      )
      val newRepos = startEnrichRequests(
        WindowCounts.newRepoRequests(events).toDF(),
        "q1-new-repos",
        config.kafka.bootstrapServers,
        checkpoints.resolve("q1-new-repos").toString
      )
      log.info(
        s"Q1 running: ${config.streaming.windowMinutes}-minute windows, ${config.streaming.watermarkMinutes}-minute " +
          s"watermark, HLL rsd ${config.streaming.distinctUsersRsd}, Count-Min top 10 ε ${config.streaming.top10Epsilon} " +
          s"δ ${config.streaming.top10Delta}, checkpoints in ${checkpoints.toAbsolutePath}"
      )

      spark.streams.awaitAnyTermination()
      Seq(windows, users, newRepos).foreach(_.exception.foreach(e => throw e))
    } finally {
      sink.close()
      spark.stop()
    }
  }

  /** A local session in UTC (contracts.md, convention 3). Under spark-submit the master comes from
    * `--master`; from sbt or the IDE it is `local[*]`.
    *
    * Logs: Spark at WARN, our own `starstorm` classes at INFO. Spark's INFO lines (several per micro-batch,
    * several batches a second at 50x) fill gigabytes of container logs in one replay.
    */
  def session(appName: String): SparkSession = {
    val builder = SparkSession
      .builder()
      .appName(appName)
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", ShufflePartitions.toLong)
    val spark = (if (new SparkConf().contains("spark.master")) builder else builder.master("local[*]")).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    Configurator.setLevel("starstorm", Level.INFO)
    spark
  }

  def startWindows(rows: Dataset[RepoWindow], sink: WindowsSink, checkpoint: String): StreamingQuery = {
    val write: (Dataset[RepoWindow], Long) => Unit = sink.write
    rows.writeStream
      .queryName("q1-windows")
      .outputMode("append")
      .option("checkpointLocation", checkpoint)
      .foreachBatch(write)
      .start()
  }

  def startWindowUsers(rows: DataFrame, sink: WindowsSink, checkpoint: String): StreamingQuery = {
    val write: (DataFrame, Long) => Unit = sink.writeDistinctUsers
    rows.writeStream
      .queryName("q1-window-users")
      .outputMode("append")
      .option("checkpointLocation", checkpoint)
      .foreachBatch(write)
      .start()
  }

  /** Streams `RepoToEnrich` rows to `repos-to-enrich` (key = repo, value = the contract JSON, empty
    * `description` left out). Used by Q1 (new repos) and Q3 (attention).
    */
  def startEnrichRequests(requests: DataFrame, queryName: String, bootstrapServers: String, checkpoint: String): StreamingQuery =
    requests
      .select(col("repo").as("key"), to_json(struct(requests.columns.map(col): _*), Json.SparkOptions).as("value"))
      .writeStream
      .queryName(queryName)
      .outputMode("append")
      .format("kafka")
      .option("kafka.bootstrap.servers", bootstrapServers)
      .option("topic", Topics.ReposToEnrich.name)
      .option("checkpointLocation", checkpoint)
      .start()
}
