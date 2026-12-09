package starstorm.streaming.alerts

import java.nio.file.{Files, Path, Paths}
import java.time.{Instant, LocalDate}
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{Dataset, SQLContext, SparkSession}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.functions.{col, lit, typedLit}
import org.apache.spark.sql.types.{StringType, StructType, TimestampType}

import starstorm.common.config.StarStormConfig
import starstorm.common.model.{AlertChangeKind, EventType, GhEvent, RepoWindow, SpikeRuleName}
import starstorm.streaming.windows.{EventStream, WindowCounts, WindowsJob}

/** Runs Q2's real streaming query over one GH Archive day without Kafka, to check and tune the spike rules
  * (STA-18 "Done when"; ERD §8) and the suspicious badge (STA-19): the day's (repo, window) rows are counted
  * from the raw files with Q1's own code, then fed to [[Episodes.changes]] with the day's stars, one hour per
  * micro-batch, as a replay would.
  *
  * {{{
  *   sbt "streaming/Test/runMain starstorm.streaming.alerts.AlertsReplayCheck"              12 March, both rules
  *   sbt "streaming/Test/runMain starstorm.streaming.alerts.AlertsReplayCheck 2025-03-12 a/b c/d"   and these repos
  *   sbt "streaming/Test/runMain starstorm.streaming.alerts.AlertsReplayCheck 2025-03-11 --min-stars=40"
  * }}}
  *
  * `--min-stars=N` overrides `starFarm.minStarsPerHour`, to tune it. Baselines come from MongoDB `baselines`
  * (run the baselines batch first). Nothing is written to MongoDB or Kafka; the changes and the suspicious
  * alerts' stargazers go to TSV files under `modules/streaming/target/replay-check/`.
  */
object AlertsReplayCheck {

  private val Watched = Seq("microsoft/typescript-go", "codecrafters-io/build-your-own-x")

  /** A change with its star-farm share, as written to `alerts`. */
  private type Change = AlertUpdate

  def main(args: Array[String]): Unit = {
    val (flags, rest) = args.partition(_.startsWith("--"))
    val loaded        = StarStormConfig.load()
    val minStars      = flags.collectFirst { case f if f.startsWith("--min-stars=") => f.stripPrefix("--min-stars=").toInt }
    val config        = minStars.fold(loaded)(n => loaded.copy(starFarm = loaded.starFarm.copy(minStarsPerHour = n)))
    val day           = rest.headOption.map(LocalDate.parse).getOrElse(LocalDate.parse(config.replay.date))
    val watched       = Watched ++ rest.drop(1)
    val spark         = WindowsJob.session("q2-replay-check")
    try {
      val events = dayEvents(spark, config, day)
      val rows   = dayWindows(spark, config, events)
      val stars  = events.where(col("eventType") === EventType.Watch).collect().sortBy(_.createdAt.toEpochMilli)
      println(
        s"$day: ${rows.length} (repo, window) rows with attention, ${rows.map(_.repo).distinct.length} repos, " +
          s"${stars.length} stars; star farm = ${config.starFarm.minStarsPerHour}+ stars/hour, suspicious above " +
          s"${config.starFarm.suspiciousShare}"
      )
      val exact = ExactStars(stars, config.streaming.windowMinutes)
      println(s"Exact: ${exact.farms(config.starFarm.minStarsPerHour).size} star-farm accounts on $day")

      val baselineRule = SpikeRule.fromConfig(config.spike.copy(rule = SpikeRuleName.Baseline), AlertsJob.loadBaselines(spark, config))
      val fixedRule    = SpikeRule.fromConfig(config.spike.copy(rule = SpikeRuleName.Fixed), sys.error("not needed"))
      val out          = Paths.get("modules/streaming/target/replay-check")
      for (rule <- Seq(baselineRule, fixedRule)) {
        val episodes = Episodes(rule, config.streaming.windowMinutes, config.spike.closeAfterQuietWindows, config.starFarm)
        val changes  = replay(spark, episodes, rows, stars)
        report(rule.name, changes, watched)
        dump(out.resolve(s"$day-${rule.name}-changes.tsv"), changes)
        suspicious(out.resolve(s"$day-${rule.name}-suspicious.tsv"), changes, exact, episodes)
      }
    } finally spark.stop()
  }

  /** The day's events from the raw files, cleaned as Q1 cleans them. */
  private def dayEvents(spark: SparkSession, config: StarStormConfig, day: LocalDate): Dataset[GhEvent] = {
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
    EventStream.clean(events, config.streaming.watermarkMinutes).cache()
  }

  /** The day's rows as Q1 publishes them to `repo-windows` (attention > 0), in window order. */
  private def dayWindows(spark: SparkSession, config: StarStormConfig, events: Dataset[GhEvent]): Array[RepoWindow] = {
    import spark.implicits._
    WindowCounts
      .repoWindows(events, config.streaming.windowMinutes)
      .where(col("attention") > 0)
      .withColumn("eventsByType", typedLit(Map.empty[String, Long]))
      .as[RepoWindow]
      .collect()
      .sortBy(w => (w.windowStart.toEpochMilli, w.repo))
  }

  /** Feeds the rows and stars to the Q2 query, one hour per micro-batch, and returns every change. */
  private def replay(spark: SparkSession, episodes: Episodes, rows: Array[RepoWindow], stars: Array[GhEvent]): Seq[Change] = {
    implicit val ctx: SQLContext = spark.sqlContext
    import spark.implicits._
    val input   = MemoryStream[RepoWindow]
    val events  = MemoryStream[GhEvent]
    val changes = ArrayBuffer.empty[Change]
    val collect: (Dataset[AlertUpdate], Long) => Unit = (batch, _) => changes ++= batch.collect()
    val query = episodes
      .changes(input.toDS(), events.toDS(), AlertsJob.WatermarkMinutes)
      .writeStream
      .outputMode("update")
      .option("checkpointLocation", Files.createTempDirectory("q2-replay-check").toString)
      .foreachBatch(collect)
      .start()
    try {
      val starsByHour = stars.groupBy(_.createdAt.toEpochMilli / 3600000L)
      rows.groupBy(_.windowStart.toEpochMilli / 3600000L).toSeq.sortBy(_._1).foreach { case (h, hour) =>
        events.addData(starsByHour.getOrElse(h, Array.empty[GhEvent]).toSeq)
        input.addData(hour.toSeq)
        query.processAllAvailable()
      }
    } finally query.stop()
    changes.toSeq
  }

  private def report(rule: String, changes: Seq[Change], watched: Seq[String]): Unit = {
    val latest = latestPerAlert(changes)
    val opened = changes.count(_.change.change == AlertChangeKind.Opened)
    println(
      s"\n== Rule '$rule': $opened alerts opened on ${latest.map(_.change.repo).distinct.size} repos, " +
        s"${latest.count(_.change.end.isDefined)} closed by the end of the day, ${latest.count(_.change.end.isEmpty)} still active, " +
        s"${latest.count(_.change.suspicious)} suspicious at their latest change " +
        s"(${changes.filter(_.change.suspicious).map(_.change.alertId).distinct.size} ever)"
    )
    println("Top 15 alerts by peak attention:")
    latest.sortBy(a => (-a.change.peakScore, a.change.start.toEpochMilli)).take(15).foreach(a => println("  " + line(a)))
    println("Top 20 suspicious alerts by peak attention:")
    latest.filter(_.change.suspicious).sortBy(a => (-a.change.peakScore, a.change.start.toEpochMilli)).take(20).foreach(a => println("  " + line(a)))
    watched.foreach { repo =>
      val alerts = latest.filter(_.change.repo == repo).sortBy(_.change.start.toEpochMilli)
      println(s"$repo: ${if (alerts.isEmpty) "no alert" else s"${alerts.size} alert(s)"}")
      alerts.foreach(a => println("  " + line(a)))
    }
  }

  private def latestPerAlert(changes: Seq[Change]): Seq[Change] =
    changes.groupBy(_.change.alertId).values.map(_.maxBy(_.change.windowEnd.toEpochMilli)).toSeq

  /** Every change, one per line (alertId, repo, change, status, start, end, windowEnd, latest, peak, baseline,
    * suspicious, starFarmShare), to compare with an independent recount.
    */
  private def dump(path: Path, changes: Seq[Change]): Unit = {
    Files.createDirectories(path.getParent)
    val lines = changes.map { u =>
      val c = u.change
      Seq(c.alertId, c.repo, c.change, c.status, c.start, c.end.getOrElse("-"), c.windowEnd, c.latestScore, c.peakScore,
        c.baseline.getOrElse("-"), c.suspicious, "%.4f".formatLocal(Locale.ROOT, u.starFarmShare)).mkString("\t")
    }
    Files.write(path, lines.asJava)
    println(s"${changes.size} changes written to ${path.toAbsolutePath}")
  }

  /** Compares each alert's star-farm share (Count-Min) with the exact share, and writes the stargazers of
    * every alert that was ever suspicious, for the hand check (ERD §8): alertId, repo, account, window, the
    * account's exact stars in the hour ending at that window's end, and its stars all day.
    */
  private def suspicious(path: Path, changes: Seq[Change], exact: ExactStars, episodes: Episodes): Unit = {
    val windowMs = episodes.windowMinutes * 60000L
    val min      = episodes.starFarm.minStarsPerHour
    val latest   = latestPerAlert(changes)
    // An alert's stars: its windows from the start up to its close (or the end of the day while still active).
    def starsOf(a: AlertUpdate): Seq[(String, Long)] = {
      val until = a.change.end.fold(Long.MaxValue)(_.toEpochMilli + episodes.closeAfterQuietWindows * windowMs)
      exact.stargazers(a.change.repo).filter { case (_, w) => w >= a.change.start.toEpochMilli && w < until }
    }
    val diffs = latest.map { a =>
      val s     = starsOf(a)
      val share = if (s.isEmpty) 0.0 else s.count { case (actor, w) => exact.hourCount(actor, w) >= min }.toDouble / s.size
      (a, share, share > episodes.starFarm.suspiciousShare)
    }
    val all       = latest.flatMap(starsOf)
    val farmStars = all.count { case (actor, w) => exact.hourCount(actor, w) >= min }
    val farmsOnAlerts = all.collect { case (actor, w) if exact.hourCount(actor, w) >= min => actor }.distinct.size
    println(
      s"Alerts' stars (exact): ${all.size}, $farmStars of them from $farmsOnAlerts star-farm accounts; " +
        s"${diffs.count(_._2 > 0)} alerts with any; largest exact share ${"%.4f".formatLocal(Locale.ROOT, if (diffs.isEmpty) 0.0 else diffs.map(_._2).max)}; " +
        s"Q2 counted ${latest.count(_.starFarmShare > 0)} alerts with any"
    )
    val agree  = diffs.count { case (a, _, s) => a.change.suspicious == s }
    val maxErr = if (diffs.isEmpty) 0.0 else diffs.map { case (a, share, _) => math.abs(a.starFarmShare - share) }.max
    println(
      s"Badge vs exact counts: $agree of ${diffs.size} alerts agree on 'suspicious' at their latest change; " +
        s"largest share difference ${"%.4f".formatLocal(Locale.ROOT, maxErr)}"
    )
    diffs.filter { case (a, _, s) => a.change.suspicious != s }.take(10).foreach { case (a, share, _) =>
      println(s"  differs: ${a.change.alertId} share ${a.starFarmShare} (exact $share)")
    }

    val flagged = changes.filter(_.change.suspicious).map(_.change.alertId).toSet
    val lines = latest.filter(a => flagged(a.change.alertId)).sortBy(a => -a.change.peakScore).flatMap { a =>
      starsOf(a).map { case (actor, w) =>
        Seq(a.change.alertId, a.change.repo, actor, Instant.ofEpochMilli(w), exact.hourCount(actor, w), exact.dayCount(actor)).mkString("\t")
      }
    }
    Files.createDirectories(path.getParent)
    Files.write(path, ("alertId\trepo\taccount\twindowStart\tstarsInHour\tstarsInDay" +: lines).asJava)
    println(s"${flagged.size} suspicious alerts, ${lines.size} of their stars written to ${path.toAbsolutePath}")
  }

  private def line(u: Change): String = {
    val a = u.change
    "%-45s start %s  end %s  peak %5d  baseline %-7s  farm share %.2f%s".formatLocal(
      Locale.ROOT,
      a.repo,
      hm(a.start),
      a.end.map(hm).getOrElse("active"),
      a.peakScore,
      a.baseline.map(b => "%.2f".formatLocal(Locale.ROOT, b)).getOrElse("-"),
      u.starFarmShare,
      if (a.suspicious) "  SUSPICIOUS" else ""
    )
  }

  private def hm(t: Instant): String = t.toString.substring(11, 16)
}

/** Exact star counts of a day, the same way Q2 counts them: one star per (repo, account, window). */
final class ExactStars private (perWindow: Map[String, Map[Long, Int]], byRepo: Map[String, Seq[(String, Long)]], windowMs: Long) {

  /** The account's stars in the hour ending at the end of the window starting at `windowStartMs`. */
  def hourCount(actor: String, windowStartMs: Long): Int = {
    val counts = perWindow.getOrElse(actor, Map.empty)
    (0 until (3600000L / windowMs).toInt).map(k => counts.getOrElse(windowStartMs - k * windowMs, 0)).sum
  }

  def dayCount(actor: String): Int = perWindow.getOrElse(actor, Map.empty).values.sum

  /** (account, window start) of every star of the repo. */
  def stargazers(repo: String): Seq[(String, Long)] = byRepo.getOrElse(repo, Seq.empty)

  /** Accounts that were star farms in at least one window. */
  def farms(minStarsPerHour: Int): Set[String] =
    perWindow.keys.filter(a => perWindow(a).keys.exists(w => hourCount(a, w) >= minStarsPerHour)).toSet
}

object ExactStars {
  def apply(stars: Seq[GhEvent], windowMinutes: Int): ExactStars = {
    val windowMs  = windowMinutes * 60000L
    val distinct  = stars.map(e => (e.repo, e.actor, Math.floorDiv(e.createdAt.toEpochMilli, windowMs) * windowMs)).distinct
    val perWindow = mutable.Map.empty[String, mutable.Map[Long, Int]]
    distinct.foreach { case (_, actor, w) =>
      val m = perWindow.getOrElseUpdate(actor, mutable.Map.empty)
      m(w) = m.getOrElse(w, 0) + 1
    }
    val byRepo = distinct.groupBy(_._1).map { case (repo, s) => repo -> s.map { case (_, a, w) => (a, w) } }
    new ExactStars(perWindow.map { case (a, m) => a -> m.toMap }.toMap, byRepo, windowMs)
  }
}
