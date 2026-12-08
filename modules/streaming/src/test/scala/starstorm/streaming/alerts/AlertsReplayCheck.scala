package starstorm.streaming.alerts

import java.nio.file.{Files, Path, Paths}
import java.time.{Instant, LocalDate}
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{Dataset, SQLContext, SparkSession}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.functions.{col, lit, typedLit}
import org.apache.spark.sql.types.{StringType, StructType, TimestampType}

import starstorm.common.config.StarStormConfig
import starstorm.common.model.{AlertChange, AlertChangeKind, GhEvent, RepoWindow, SpikeRuleName}
import starstorm.streaming.windows.{EventStream, WindowCounts, WindowsJob}

/** Runs Q2's real streaming query over one GH Archive day without Kafka, to check and tune the spike rules
  * (STA-18 "Done when"; ERD §8): the day's (repo, window) rows are counted from the raw files with Q1's own
  * code, then fed to [[Episodes.changes]] one hour per micro-batch, as a replay would.
  *
  * {{{
  *   sbt "streaming/Test/runMain starstorm.streaming.alerts.AlertsReplayCheck"              12 March, both rules
  *   sbt "streaming/Test/runMain starstorm.streaming.alerts.AlertsReplayCheck 2025-03-12 a/b c/d"   and these repos
  * }}}
  *
  * Baselines come from MongoDB `baselines` (run the baselines batch first). Nothing is written anywhere.
  */
object AlertsReplayCheck {

  private val Watched = Seq("microsoft/typescript-go", "codecrafters-io/build-your-own-x")

  def main(args: Array[String]): Unit = {
    val config  = StarStormConfig.load()
    val day     = args.headOption.map(LocalDate.parse).getOrElse(LocalDate.parse(config.replay.date))
    val watched = Watched ++ args.drop(1)
    val spark   = WindowsJob.session("q2-replay-check")
    try {
      val rows = dayWindows(spark, config, day)
      println(s"$day: ${rows.length} (repo, window) rows with attention, ${rows.map(_.repo).distinct.length} repos")

      val baselineRule = SpikeRule.fromConfig(config.spike.copy(rule = SpikeRuleName.Baseline), AlertsJob.loadBaselines(spark, config))
      val fixedRule    = SpikeRule.fromConfig(config.spike.copy(rule = SpikeRuleName.Fixed), sys.error("not needed"))
      for (rule <- Seq(baselineRule, fixedRule)) {
        val episodes = Episodes(rule, config.streaming.windowMinutes, config.spike.closeAfterQuietWindows)
        val changes = replay(spark, episodes, rows)
        report(rule.name, changes, watched)
        dump(Paths.get("modules/streaming/target/replay-check").resolve(s"$day-${rule.name}-changes.tsv"), changes)
      }
    } finally spark.stop()
  }

  /** The day's rows as Q1 publishes them to `repo-windows` (attention > 0), in window order. */
  private def dayWindows(spark: SparkSession, config: StarStormConfig, day: LocalDate): Array[RepoWindow] = {
    import spark.implicits._
    val files = (0 until 24).map(h => Paths.get(config.replay.dataDir).resolve(s"$day-$h.json.gz")).filter(p => Files.isRegularFile(p))
    require(files.size == 24, s"expected 24 hour files of $day in ${config.replay.dataDir}, found ${files.size}")
    val schema = new StructType()
      .add("id", StringType)
      .add("type", StringType)
      .add("actor", new StructType().add("login", StringType))
      .add("repo", new StructType().add("name", StringType))
      .add("created_at", StringType)
    val events = spark.read
      .schema(schema)
      .json(files.map(_.toString): _*)
      .select(
        col("id"),
        col("type").as("eventType"),
        col("repo.name").as("repo"),
        col("actor.login").as("actor"),
        col("created_at").cast(TimestampType).as("createdAt"),
        lit(null).cast(StringType).as("refType"),
        lit(null).cast(StringType).as("description")
      )
      .where(col("id").isNotNull && col("repo").isNotNull && col("actor").isNotNull && col("createdAt").isNotNull)
      .as[GhEvent]
    WindowCounts
      .repoWindows(EventStream.clean(events, config.streaming.watermarkMinutes), config.streaming.windowMinutes)
      .where(col("attention") > 0)
      .withColumn("eventsByType", typedLit(Map.empty[String, Long]))
      .as[RepoWindow]
      .collect()
      .sortBy(w => (w.windowStart.toEpochMilli, w.repo))
  }

  /** Feeds the rows to the Q2 query, one hour of windows per micro-batch, and returns every change. */
  private def replay(spark: SparkSession, episodes: Episodes, rows: Array[RepoWindow]): Seq[AlertChange] = {
    implicit val ctx: SQLContext = spark.sqlContext
    import spark.implicits._
    val input   = MemoryStream[RepoWindow]
    val changes = ArrayBuffer.empty[AlertChange]
    val collect: (Dataset[AlertChange], Long) => Unit = (batch, _) => changes ++= batch.collect()
    val query = episodes
      .changes(input.toDS(), AlertsJob.WatermarkMinutes)
      .writeStream
      .outputMode("update")
      .option("checkpointLocation", Files.createTempDirectory("q2-replay-check").toString)
      .foreachBatch(collect)
      .start()
    try {
      rows.groupBy(_.windowStart.toEpochMilli / 3600000L).toSeq.sortBy(_._1).foreach { case (_, hour) =>
        input.addData(hour.toSeq)
        query.processAllAvailable()
      }
    } finally query.stop()
    changes.toSeq
  }

  private def report(rule: String, changes: Seq[AlertChange], watched: Seq[String]): Unit = {
    val latest = changes.groupBy(_.alertId).values.map(_.maxBy(_.windowEnd.toEpochMilli)).toSeq
    val opened = changes.count(_.change == AlertChangeKind.Opened)
    println(
      s"\n== Rule '$rule': $opened alerts opened on ${latest.map(_.repo).distinct.size} repos, " +
        s"${latest.count(_.end.isDefined)} closed by the end of the day, ${latest.count(_.end.isEmpty)} still active"
    )
    println("Top 15 alerts by peak attention:")
    latest.sortBy(a => (-a.peakScore, a.start.toEpochMilli)).take(15).foreach(a => println("  " + line(a)))
    watched.foreach { repo =>
      val alerts = latest.filter(_.repo == repo).sortBy(_.start.toEpochMilli)
      println(s"$repo: ${if (alerts.isEmpty) "no alert" else s"${alerts.size} alert(s)"}")
      alerts.foreach(a => println("  " + line(a)))
    }
  }

  /** Every change, one per line (alertId, repo, change, status, start, end, windowEnd, latest, peak, baseline), to
    * compare with an independent recount.
    */
  private def dump(path: Path, changes: Seq[AlertChange]): Unit = {
    Files.createDirectories(path.getParent)
    val lines = changes.map { c =>
      Seq(c.alertId, c.repo, c.change, c.status, c.start, c.end.getOrElse("-"), c.windowEnd, c.latestScore, c.peakScore,
        c.baseline.getOrElse("-")).mkString("\t")
    }
    Files.write(path, lines.asJava)
    println(s"${changes.size} changes written to ${path.toAbsolutePath}")
  }

  private def line(a: AlertChange): String =
    "%-45s start %s  end %s  peak %5d  baseline %s".formatLocal(
      Locale.ROOT,
      a.repo,
      hm(a.start),
      a.end.map(hm).getOrElse("active"),
      a.peakScore,
      a.baseline.map(b => "%.2f".formatLocal(Locale.ROOT, b)).getOrElse("-")
    )

  private def hm(t: Instant): String = t.toString.substring(11, 16)
}
