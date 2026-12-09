package starstorm.streaming.alerts

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{Dataset, SQLContext}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.streaming.StreamingQuery

import starstorm.common.kafka.Json
import starstorm.common.model.{AlertChange, AlertChangeKind, GhEvent, RepoWindow}
import starstorm.streaming.windows.SparkSuite

import Rw.at

/** Q2 as a real stream: state across micro-batches, closing by event-time timeout, restart (FR-016). */
class AlertsStreamSpec extends SparkSuite {

  // Each test runs several micro-batches; on a busy laptop (e.g. with the Docker pipeline running) that takes
  // longer than munit's default 30 s.
  override val munitTimeout: scala.concurrent.duration.Duration = scala.concurrent.duration.Duration(3, "min")

  private lazy val episodes = Episodes(Rules.baseline(spark, "a/x" -> 2.0), windowMinutes = 5, closeAfterQuietWindows = 3)

  /** One run of the Q2 query on an in-memory source, collecting every change. */
  private final class Run(input: MemoryStream[RepoWindow], events: MemoryStream[GhEvent], checkpoint: String) {
    val updates = ArrayBuffer.empty[AlertUpdate]
    def changes: Seq[AlertChange] = updates.synchronized(updates.map(_.change).toSeq)
    private val collect: (Dataset[AlertUpdate], Long) => Unit = (batch, _) => {
      val got = batch.collect()
      updates.synchronized(updates ++= got)
    }
    private var query: StreamingQuery = _

    def start(): this.type = {
      query = episodes
        .changes(input.toDS(), events.toDS(), AlertsJob.WatermarkMinutes)
        .writeStream
        .outputMode("update")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(collect)
        .start()
      this
    }

    /** Adds the rows as one micro-batch and waits until it (and any batch the watermark triggers) is done. */
    def batch(rows: RepoWindow*): this.type = {
      input.addData(rows)
      query.processAllAvailable()
      this
    }

    /** Adds stars and windows together as one micro-batch. */
    def batch(stars: Seq[GhEvent], rows: RepoWindow*): this.type = {
      events.addData(stars)
      batch(rows: _*)
    }

    /** Rows of another repo far later, so the watermark passes every earlier closing time. Two batches: the
      * watermark computed at the end of one batch is applied in the next.
      */
    def advanceTo(hm: String): this.type = batch(Rw("z/clock", hm, 1)).batch(Rw("z/clock", hm, 1))

    def stop(): Unit = query.stop()

    def of(repo: String): Seq[(String, String, Option[String])] =
      changes.filter(_.repo == repo).map(c => (c.change, c.windowEnd.toString, c.end.map(_.toString)))
  }

  private def newRun(checkpoint: String = tempDir("q2-checkpoint").toString): (MemoryStream[RepoWindow], MemoryStream[GhEvent], Run) = {
    implicit val ctx: SQLContext = spark.sqlContext
    import spark.implicits._
    val input  = MemoryStream[RepoWindow]
    val events = MemoryStream[GhEvent]
    (input, events, new Run(input, events, checkpoint))
  }

  test("an alert stays open across micro-batches and is updated in place") {
    val (_, _, run) = newRun()
    run.start().batch(Rw("a/x", "15:05", 30)).batch(Rw("a/x", "15:10", 45)).stop()
    assertEquals(
      run.changes.map(c => (c.change, c.alertId, c.peakScore)),
      Seq((AlertChangeKind.Opened, "a/x|2025-03-12T15:05:00Z", 30L), (AlertChangeKind.Updated, "a/x|2025-03-12T15:05:00Z", 45L))
    )
  }

  test("US2 scenario 5: a repo that goes silent is closed once the watermark passes its 3rd quiet window") {
    val (_, _, run) = newRun()
    run.start().batch(Rw("a/x", "15:05", 30))
    // 3rd quiet window ends 15:25. With a 20-minute watermark, rows up to 15:45 don't close it yet.
    run.advanceTo("15:40")
    assertEquals(run.of("a/x").map(_._1), Seq(AlertChangeKind.Opened))
    run.advanceTo("15:45") // window end 15:50 -> watermark 15:30 > 15:25
    run.stop()
    assertEquals(
      run.of("a/x"),
      Seq(
        (AlertChangeKind.Opened, "2025-03-12T15:10:00Z", None),
        (AlertChangeKind.Closed, "2025-03-12T15:25:00Z", Some("2025-03-12T15:10:00Z"))
      )
    )
  }

  test("a window more than 20 minutes behind the latest one is dropped (e.g. sent again after a Q1 crash)") {
    val (_, _, run) = newRun()
    run.start().advanceTo("16:00") // watermark 15:45
    run.batch(Rw("a/x", "15:30", 30)) // ends 15:35: too late
    run.batch(Rw("a/x", "15:45", 30)) // ends 15:50: in time
    run.stop()
    assertEquals(run.of("a/x").map(_._2), Seq("2025-03-12T15:50:00Z"))
  }

  test("FR-016: after a restart from the checkpoint the open alert continues; nothing is opened twice") {
    val chunks = Seq(
      Seq(Rw("a/x", "15:05", 30)),
      Seq(Rw("a/x", "15:10", 40)),
      Seq(Rw("a/x", "15:15", 50), Rw("a/x", "15:20", 3))
    )
    val (_, _, once) = newRun()
    once.start()
    chunks.foreach(c => once.batch(c: _*))
    once.advanceTo("16:00").stop()

    val checkpoint     = tempDir("q2-checkpoint").toString
    val (input, events, first) = newRun(checkpoint)
    first.start()
    chunks.take(2).foreach(c => first.batch(c: _*))
    first.stop()
    val restarted = new Run(input, events, checkpoint).start()
    restarted.batch(chunks(2): _*).advanceTo("16:00").stop()

    assertEquals(first.of("a/x") ++ restarted.of("a/x"), once.of("a/x"))
    assertEquals(once.of("a/x").map(_._1), Seq("opened", "updated", "updated", "closed"))
  }

  test("US4: stars from github-events reach the badge; a star farm's stars make the alert suspicious") {
    def star(repo: String, actor: String, hm: String, sec: Int = 0): GhEvent =
      GhEvent(s"$repo-$actor-$hm-$sec", "WatchEvent", repo, actor, at(hm).plusSeconds(sec))
    val farm  = (1 to 50).map(i => star(s"other/r$i", "farm", "15:00"))
    val other = Seq(star("a/x", "farm", "15:05"), star("a/x", "alice", "15:05"), star("a/x", "dependabot[bot]", "15:05"))
    val (_, _, run) = newRun()
    run.start().batch(farm ++ other, Rw("a/x", "15:05", 30)) // 1 of 2 human stars from a farm: not more than half
    run.batch(Seq(star("a/x", "farm", "15:10", 1), star("a/x", "farm", "15:10", 2)), Rw("a/x", "15:10", 40)) // 2 of 3
    run.stop()
    val got = run.updates.map(u => (u.change.change, u.change.suspicious, u.starFarmShare)).toSeq
    assertEquals(got, Seq((AlertChangeKind.Opened, false, 0.5), (AlertChangeKind.Updated, true, 2.0 / 3)))
  }

  test("repo-windows JSON from Q1 parses back to the same rows") {
    import spark.implicits._
    val rows = Seq(
      RepoWindow("a/x", at("15:05"), at("15:10"), Map("WatchEvent" -> 118L, "ForkEvent" -> 9L), 118, 9, 136),
      RepoWindow("a/y", at("15:05"), at("15:10"), Map.empty, 0, 1, 2)
    )
    val records = (rows.map(Json.write(_)) :+ """{"repo":"broken"}""").toDF("value")
    assertEquals(AlertsJob.parse(records).collect().toSeq, rows)
  }
}
