package starstorm.streaming.attention

import java.time.Instant

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{Dataset, SQLContext}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.streaming.StreamingQuery

import starstorm.common.model.{EnrichReason, GhEvent, RepoToEnrich}
import starstorm.streaming.windows.{EventStream, SparkSuite}
import starstorm.streaming.windows.Ev._

/** Q3 (F5, STA-17): attention over a 1-hour window sliding every 5 minutes, ≥ 10 → `repos-to-enrich`. */
class AttentionScoresSpec extends SparkSuite {

  private def requests(events: GhEvent*): Seq[RepoToEnrich] = {
    import spark.implicits._
    AttentionScores
      .requests(EventStream.clean(events.toDS(), watermarkMinutes = 10), windowMinutes = 60, slideMinutes = 5, threshold = 10)
      .collect()
      .toSeq
  }

  /** `n` distinct users starring `repo`, one a minute from 15:00. */
  private def stars(repo: String, n: Int, from: Int = 0): Seq[GhEvent] =
    (0 until n).map(i => star(s"$repo-s${from + i}", repo, s"user${from + i}", f"15:${i % 60}%02d:00"))

  test("FR-007, US3 scenario 1: a repo with attention 10 in an hour is requested, once per 1-hour window it reaches 10 in") {
    val got = requests(stars("a/hot", 10): _*)
    // Stars at 15:00 … 15:09: every window [s, s + 60 min) with 14:10 ≤ s ≤ 15:00 holds all ten.
    val ends = (0 to 10).map(k => Instant.parse("2025-03-12T15:10:00Z").plusSeconds(300L * k))
    assertEquals(got.map(_.at).sorted, ends)
    assert(got.forall(r => r.repo == "a/hot" && r.reason == EnrichReason.Attention && r.description.isEmpty))
  }

  test("attention is distinct stars + 2 x distinct forks; 9 is not enough") {
    val forks    = (1 to 5).map(i => fork(s"f$i", "a/forked", s"forker$i", "15:30:00"))          // 10
    val mixed    = (1 to 4).map(i => fork(s"m$i", "a/mixed", s"forker$i", "15:30:00")) :+
      star("m5", "a/mixed", "starer", "15:31:00")                                                // 9
    val repeated = stars("a/repeat", 9) ++ Seq(star("again", "a/repeat", "user0", "15:40:00"))  // user0 twice: 9
    val bots     = stars("a/bots", 9) :+ star("bot", "a/bots", "helper[bot]", "15:20:00")       // bot doesn't count: 9
    val pushes   = stars("a/pushed", 9) :+ push("p", "a/pushed", "pusher", "15:20:00")          // pushes don't count: 9

    assertEquals(requests(forks ++ mixed ++ repeated ++ bots ++ pushes: _*).map(_.repo).toSet, Set("a/forked"))
  }

  test("only events inside the same hour add up") {
    val early = (0 until 5).map(i => star(s"e$i", "a/spread", s"early$i", f"14:0$i%d:00"))
    val late  = (0 until 5).map(i => star(s"l$i", "a/spread", s"late$i", f"15:0$i%d:00"))   // 1 h later: no window holds all 10
    assertEquals(requests(early ++ late: _*), Seq.empty)
    val near = (0 until 5).map(i => star(s"n$i", "a/spread", s"late$i", f"14:5$i%d:00"))    // 50 min after: some windows hold all 10
    assert(requests(early ++ near: _*).nonEmpty)
  }

  /** One run of Q3 on an in-memory source, collecting every emitted request. */
  private final class Run(input: MemoryStream[GhEvent], checkpoint: String) {
    val rows = ArrayBuffer.empty[RepoToEnrich]
    private val collect: (Dataset[RepoToEnrich], Long) => Unit = (batch, _) => {
      val got = batch.collect()
      rows.synchronized(rows ++= got)
    }
    private var query: StreamingQuery = _

    def start(): this.type = {
      query = AttentionScores
        .requests(
          EventStream.clean(AttentionScores.starsAndForks(input.toDS()), watermarkMinutes = 10),
          windowMinutes = 60,
          slideMinutes = 5,
          threshold = 10
        )
        .writeStream
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(collect)
        .start()
      this
    }

    def batch(events: GhEvent*): this.type = { input.addData(events); query.processAllAvailable(); this }

    /** Stars far later (pushes don't move Q3's watermark: they are dropped first), so every window closes. */
    def flush(): this.type =
      batch(star("flush-1", "z/flush", "zed", "19:00:00")).batch(star("flush-2", "z/flush", "zed", "19:00:01"))

    def stop(): Unit = query.stop()

    def requests: Seq[(String, Instant)] = rows.filterNot(_.repo == "z/flush").map(r => r.repo -> r.at).sorted.toSeq
  }

  private def newRun(checkpoint: String): (MemoryStream[GhEvent], Run) = {
    implicit val ctx: SQLContext = spark.sqlContext
    import spark.implicits._
    val input = MemoryStream[GhEvent]
    (input, new Run(input, checkpoint))
  }

  test("on a stream each (repo, window) is sent once, after the watermark passes the window's end") {
    val (_, run) = newRun(tempDir("q3").toString)
    run.start()
    run.batch(stars("a/hot", 6): _*)
    run.batch(stars("a/hot", 4, from = 6) ++ stars("a/hot", 3): _*) // users 0–2 again: still 10 distinct
    assert(run.rows.isEmpty, s"no window is final yet, got ${run.rows}")
    run.flush().stop()
    assertEquals(run.requests.size, 11)
    assertEquals(run.requests.distinct.size, 11, "no window sent twice")
  }

  test("restart-safe: stopping and restarting from the checkpoint sends the same requests as one run") {
    val chunks = Seq(stars("a/one", 5), stars("a/one", 5, from = 5) ++ stars("a/two", 8), stars("a/two", 3, from = 8))

    val (_, once) = newRun(tempDir("q3-once").toString)
    once.start()
    chunks.foreach(c => once.batch(c: _*))
    once.flush().stop()

    val checkpoint     = tempDir("q3-restart").toString
    val (input, first) = newRun(checkpoint)
    first.start()
    chunks.take(2).foreach(c => first.batch(c: _*))
    first.stop()
    val second = new Run(input, checkpoint).start()
    second.batch(chunks(2): _*).flush().stop()

    assert(once.requests.nonEmpty)
    assertEquals(first.requests ++ second.requests, once.requests)
  }
}
