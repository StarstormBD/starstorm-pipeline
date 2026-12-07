package starstorm.streaming.windows

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.{Dataset, SQLContext}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.streaming.StreamingQuery

import starstorm.common.model.{GhEvent, RepoWindow}

import Ev._

/** Q1 as a real stream: watermark, late events, duplicates across micro-batches, restart from the checkpoint. */
class WindowsStreamSpec extends SparkSuite {

  /** One run of the Q1 counting query on an in-memory source, collecting every emitted row. */
  private final class Run(input: MemoryStream[GhEvent], checkpoint: String) {
    val rows = ArrayBuffer.empty[RepoWindow]
    private val collect: (Dataset[RepoWindow], Long) => Unit = (batch, _) => {
      val got = batch.collect()
      rows.synchronized(rows ++= got)
    }
    private var query: StreamingQuery = _

    def start(): this.type = {
      query = WindowCounts
        .repoWindows(EventStream.clean(input.toDS(), watermarkMinutes = 10), windowMinutes = 5)
        .writeStream
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .foreachBatch(collect)
        .start()
      this
    }

    /** Adds the events as one micro-batch and waits until it is processed. */
    def batch(events: GhEvent*): this.type = {
      input.addData(events)
      query.processAllAvailable()
      this
    }

    /** Moves the watermark far past 15:xx so every earlier window is emitted. Two batches: the watermark
      * computed at the end of one batch is applied in the next.
      */
    def flush(): this.type =
      batch(push("flush-1", "z/flush", "zed", "17:00:00")).batch(push("flush-2", "z/flush", "zed", "17:00:01"))

    def stop(): Unit = query.stop()

    def byRepo: Map[(String, String), RepoWindow] =
      rows.filterNot(_.repo == "z/flush").map(w => (w.repo, w.windowStart.toString) -> w).toMap
  }

  private def newRun(): (MemoryStream[GhEvent], Run) = {
    implicit val ctx: SQLContext = spark.sqlContext
    import spark.implicits._
    val input = MemoryStream[GhEvent]
    (input, new Run(input, tempDir("q1-checkpoint").toString))
  }

  test("US1 scenario 4: an event 10 minutes late counts in its own window; later is dropped") {
    val (_, run) = newRun()
    run.start()
    run.batch(star("1", "a/on-time", "alice", "15:00:30"), star("2", "a/max", "bob", "15:20:00"))
    // The latest event time is now 15:20, so 15:10 is exactly 10 minutes late.
    run.batch(
      star("3", "a/ten-late", "carol", "15:10:00"),   // exactly 10 minutes late: counted in [15:10, 15:15)
      star("4", "a/too-late", "dave", "15:09:59")     // 10 min 1 s late: dropped
    )
    run.flush().stop()

    val rows = run.byRepo
    assertEquals(
      rows.keySet,
      Set(("a/on-time", "2025-03-12T15:00:00Z"), ("a/max", "2025-03-12T15:20:00Z"), ("a/ten-late", "2025-03-12T15:10:00Z"))
    )
    assertEquals(rows(("a/ten-late", "2025-03-12T15:10:00Z")).stars, 1L)
  }

  test("each (repo, window) is emitted once, only after the watermark passes the window's end") {
    val (_, run) = newRun()
    run.start()
    run.batch(star("1", "a/x", "alice", "15:00:30"))
    run.batch(star("2", "a/x", "bob", "15:04:00"), star("3", "a/y", "carol", "15:09:00"))
    assert(run.rows.isEmpty, s"nothing is final yet, got ${run.rows}")
    run.batch(star("4", "a/y", "dave", "15:16:00")) // watermark 15:06: [15:00, 15:05) becomes final next batch
    run.batch(star("5", "a/y", "erin", "15:16:01"))
    assertEquals(run.byRepo.keySet, Set(("a/x", "2025-03-12T15:00:00Z")))
    assertEquals(run.byRepo(("a/x", "2025-03-12T15:00:00Z")).stars, 2L)
    run.flush().stop()
    assertEquals(run.rows.count(w => w.repo == "a/x"), 1)
  }

  test("US1 scenario 3: a duplicate in a later micro-batch is still counted once") {
    val (_, run) = newRun()
    run.start()
    run.batch(star("1", "a/x", "alice", "15:00:30"), push("2", "a/x", "bob", "15:00:40"))
    run.batch(star("1", "a/x", "alice", "15:00:30"), push("2", "a/x", "bob", "15:00:40"))
    run.flush().stop()
    val w = run.byRepo(("a/x", "2025-03-12T15:00:00Z"))
    assertEquals(w.eventsByType, Map("WatchEvent" -> 1L, "PushEvent" -> 1L))
    assertEquals(w.stars, 1L)
  }

  test("FR-016: stopping and restarting from the checkpoint gives the same counts as one run") {
    val chunks = Seq(
      Seq(star("1", "a/x", "alice", "15:00:30"), fork("2", "a/x", "bob", "15:02:00"), push("3", "a/y", "carol", "15:03:00")),
      Seq(star("4", "a/x", "dave", "15:06:00"), star("1", "a/x", "alice", "15:00:30"), star("5", "a/y", "erin", "15:12:00")),
      Seq(star("6", "a/x", "fay", "15:21:00"), fork("7", "a/y", "gus", "15:04:00"), push("8", "a/z", "hal", "15:25:00"))
    )

    val (_, once) = newRun()
    once.start()
    chunks.foreach(c => once.batch(c: _*))
    once.flush().stop()

    // Same input, but the query is stopped after the second chunk and started again on the same checkpoint.
    val (_, restarted) = newRun()
    restarted.start()
    chunks.take(2).foreach(c => restarted.batch(c: _*))
    restarted.stop()
    restarted.start()
    restarted.batch(chunks(2): _*)
    restarted.flush().stop()

    assert(once.byRepo.nonEmpty)
    assertEquals(restarted.byRepo, once.byRepo)
    assertEquals(restarted.rows.size, once.rows.size, "no (repo, window) emitted twice")
  }
}
