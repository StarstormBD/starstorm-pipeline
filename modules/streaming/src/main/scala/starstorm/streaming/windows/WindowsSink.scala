package starstorm.streaming.windows

import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients}
import com.mongodb.client.model.Indexes
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.functions.{col, date_format, struct, to_json}
import org.bson.Document
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.kafka.{Json, Topics}
import starstorm.common.model.{RepoWindow, RepoWindowDoc}
import starstorm.common.mongo.{Collections, Ids}

/** Writes each Q1 micro-batch of final (repo, window) rows ([[WindowCounts.repoWindows]]):
  *
  *  1. `repo_windows` (MongoDB) and `repo-windows` (Kafka, for Q2): the rows with attention > 0
  *  1. `windows`: `totalEvents` and `eventsByType` per window across all repos, and the window's exact and
  *     Count-Min top 10 (STA-16)
  *  1. `repos`: Q1's fields, recomputed from `repo_windows` for the repos in the batch
  *
  * [[writeDistinctUsers]] adds each window's distinct users (STA-15), from Q1's `q1-window-users` query.
  *
  * Restart-safe (FR-016, N3): if Spark replays a micro-batch after a crash, every MongoDB write gives the
  * same result again. Documents have deterministic `_id`s, and `repos` totals are recomputed from
  * `repo_windows` instead of being added to. Kafka gets at-least-once delivery: a replayed batch can send
  * the same `repo-windows` row twice.
  *
  * Runs on the driver, where the one MongoClient lives; nothing here is sent to Spark tasks.
  */
final class WindowsSink(config: StarStormConfig) extends AutoCloseable {

  private val log = LoggerFactory.getLogger(getClass)

  private val mongo: MongoClient = MongoClients.create(
    MongoClientSettings
      .builder()
      .applyConnectionString(new ConnectionString(config.mongo.uri))
      .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
      .build()
  )
  private val database = mongo.getDatabase(config.mongo.database)

  // The `repos` recompute looks up a batch's repos in `repo_windows` by name.
  database.getCollection(Collections.RepoWindows).createIndex(Indexes.ascending("repo"))

  def write(batch: Dataset[RepoWindow], batchId: Long): Unit = {
    batch.persist()
    try {
      if (!batch.isEmpty) {
        val started = System.nanoTime()
        val active  = batch.where(col("attention") > 0)

        writeRepoWindows(active)
        publishRepoWindows(active)
        val windows = writeWindows(batch)
        val repos   = updateRepos(active)

        log.info(
          f"Batch $batchId: ${windows.mkString(", ")} final, $repos repos with attention, " +
            f"in ${(System.nanoTime() - started) / 1e9}%.1f s"
        )
      }
    } finally batch.unpersist()
  }

  override def close(): Unit = mongo.close()

  private def writeRepoWindows(active: Dataset[RepoWindow]): Unit = {
    import active.sparkSession.implicits._
    mongoWrite(active.map(RepoWindowDoc.from).toDF(), Collections.RepoWindows, operation = "replace")
  }

  /** Key = repo, value = the contract JSON (contracts.md, conventions 7 and 8). */
  private def publishRepoWindows(active: Dataset[RepoWindow]): Unit =
    active
      .select(
        col("repo").as("key"),
        to_json(struct(active.columns.map(col): _*), Json.SparkOptions).as("value")
      )
      .write
      .format("kafka")
      .option("kafka.bootstrap.servers", config.kafka.bootstrapServers)
      .option("topic", Topics.RepoWindows.name)
      .save()

  /** `windows`: totals per type and the two top 10s (STA-16), with $set, because the distinct users
    * (STA-15) come from another query ([[writeDistinctUsers]]) into the same documents. Returns the window
    * starts written, for the log.
    */
  private def writeWindows(batch: Dataset[RepoWindow]): Seq[String] = {
    val tops = WindowCounts.windowTop10(batch, config.streaming.top10Epsilon, config.streaming.top10Delta).toDF()
    val docs = WindowCounts
      .windowTotals(batch)
      .join(tops, Seq("windowStart"))
      .withColumn("_id", date_format(col("windowStart"), Ids.SparkTimeFormat))
      .persist()
    try {
      mongoWrite(docs, Collections.Windows, operation = "update")
      docs.select("_id").collect().map(_.getString(0)).sorted.toSeq
    } finally docs.unpersist()
  }

  /** STA-15: one micro-batch of [[WindowCounts.windowUsers]] rows (final windows) into `windows`, with $set
    * so the totals and top 10s written by [[write]] stay. Restart-safe: `_id` is the window start.
    */
  def writeDistinctUsers(batch: DataFrame, batchId: Long): Unit = {
    val docs = batch.withColumn("_id", date_format(col("windowStart"), Ids.SparkTimeFormat)).persist()
    try {
      if (!docs.isEmpty) {
        mongoWrite(docs, Collections.Windows, operation = "update")
        val rows = docs.select("_id", "distinctUsersApprox", "distinctUsersExact").collect()
        log.info(
          s"Batch $batchId distinct users: " +
            rows.map(r => s"${r.getString(0)} ${r.getLong(1)} approx / ${r.getLong(2)} exact").sorted.mkString(", ")
        )
      }
    } finally docs.unpersist()
  }

  /** Recomputes Q1's `repos` fields from all of a repo's `repo_windows` rows, inside MongoDB, and merges
    * them into `repos` without touching the enricher's fields. Returns how many repos were updated.
    */
  private def updateRepos(active: Dataset[RepoWindow]): Int = {
    val names = active.select("repo").distinct().collect().map(_.getString(0))
    names.grouped(1000).foreach { chunk =>
      val pipeline = Seq(
        new Document("$match", new Document("repo", new Document("$in", chunk.toSeq.asJava))),
        new Document(
          "$group",
          new Document("_id", "$repo")
            .append("firstSeen", new Document("$min", "$windowStart"))
            .append("lastSeen", new Document("$max", "$windowEnd"))
            .append("totalStars", new Document("$sum", "$stars"))
            .append("totalForks", new Document("$sum", "$forks"))
            .append("peakAttention", new Document("$max", "$attention"))
        ),
        new Document(
          "$merge",
          new Document("into", Collections.Repos)
            .append("on", "_id")
            .append("whenMatched", "merge")
            .append("whenNotMatched", "insert")
        )
      )
      // $merge writes nothing until the result is iterated.
      database.getCollection(Collections.RepoWindows).aggregate(pipeline.asJava).toCollection()
    }
    names.length
  }

  /** Upserts by `_id`. "replace" for collections only Q1 writes; "update" ($set of the given fields) for
    * documents that other steps also fill in.
    */
  private def mongoWrite(df: DataFrame, collection: String, operation: String): Unit =
    df.write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", config.mongo.uri)
      .option("database", config.mongo.database)
      .option("collection", collection)
      .option("operationType", operation)
      .option("upsertDocument", "true")
      .save()
}
