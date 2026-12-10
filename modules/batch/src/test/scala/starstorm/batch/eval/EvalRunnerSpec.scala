package starstorm.batch.eval

import java.time.{Instant, LocalDate}

import scala.collection.mutable

import starstorm.batch.baselines.{Ev, SparkSuite}
import starstorm.common.model.{Cost, ErrorMetric, EvalRunDoc, GhEvent, Structure}

import Ev._

/** The accuracy runner (F8, FR-010) with fake experiments whose numbers are known. */
class EvalRunnerSpec extends SparkSuite {

  private val day = LocalDate.parse("2025-03-12")
  private val now = Instant.parse("2026-12-08T14:02:11.123456Z")

  private def context(events: GhEvent*): EvalContext = {
    import spark.implicits._
    new EvalContext(spark, TestConfig.config, day, events.toDS())
  }

  private def run(experiments: Seq[Experiment], repeats: Int = 1): (EvalRunner.Report, Seq[EvalRunDoc]) = {
    val written = mutable.Buffer.empty[EvalRunDoc]
    val report  = EvalRunner.run(experiments, context(), repeats, written += _, () => now)
    (report, written.toList)
  }

  test("one eval_runs document per setting, each compared with the one exact answer") {
    val fake             = new FakeExperiment()
    val (report, stored) = run(Seq(fake))

    assertEquals(report.failures, Nil)
    assertEquals(stored, report.written)
    assertEquals(stored.map(_._id), Seq("hll|2025-03-12|x=1.0", "hll|2025-03-12|x=2.0", "hll|2025-03-12|x=4.0"))
    assertEquals(stored.map(_.error), Seq(0.01, 0.02, 0.04))
    stored.zip(Seq(1L, 2L, 4L)).foreach { case (d, x) =>
      assertEquals(d.structure, Structure.Hll)
      assertEquals(d.metric, ErrorMetric.RelativeError)
      assertEquals(d.params, Map("x" -> x.toDouble))
      assertEquals(d.approx.memoryBytes, 10 * x)
      assertEquals(d.exact.memoryBytes, 1000L)
      assert(d.approx.timeMs >= 0 && d.exact.timeMs >= 0)
      assertEquals(d.dataset, "2025-03-12")
      assertEquals(d.runAt, Instant.parse("2026-12-08T14:02:11.123Z")) // BSON dates keep milliseconds
      assertEquals(d.extraMetrics, Map.empty[String, Double])
    }
    assertEquals(fake.exactCalls, 1)
    assertEquals(fake.approxCalls, 3)
    assertEquals(stored.map(_.exact).distinct.size, 1) // the same exact cost in every row
  }

  test("--repeats: each side runs N times (median time); memory is measured once, after the clock stops") {
    val fake = new FakeExperiment()
    val (report, _) = run(Seq(fake), repeats = 3)
    assertEquals(report.written.size, 3)
    assertEquals(fake.exactCalls, 3)
    assertEquals(fake.approxCalls, 9)
    assertEquals(fake.memoryReads, 4) // 1 exact + 3 settings, not one per repeat
  }

  test("prepare runs once, before the exact side, and counts in neither side's time") {
    val calls = mutable.Buffer.empty[String]
    val fake = new FakeExperiment() {
      override def prepare(ctx: EvalContext): Unit = {
        calls += "prepare"
        ctx.memo("fake.keys")(Thread.sleep(400))
      }
      override def exact(ctx: EvalContext): Measured[Long] = { calls += "exact"; super.exact(ctx) }
    }
    val (report, stored) = run(Seq(fake), repeats = 3)
    assertEquals(report.failures, Nil)
    assertEquals(calls.toList, Seq("prepare", "exact", "exact", "exact"))
    stored.foreach(d => assert(d.exact.timeMs < 400 && d.approx.timeMs < 400, d.toString))
  }

  test("memo keeps a value per context until release") {
    val ctx   = context()
    var calls = 0
    assertEquals(ctx.memo("k") { calls += 1; "v" }, "v")
    assertEquals(ctx.memo("k") { calls += 1; "other" }, "v")
    assertEquals(calls, 1)
    ctx.release()
    assertEquals(ctx.memo("k") { calls += 1; "after" }, "after")
  }

  test("a failing setting is reported; the other settings and experiments still run") {
    val broken           = new FakeExperiment(failApproxAt = Some(2.0))
    val other            = new FakeExperiment(structure = Structure.Bloom)
    val (report, stored) = run(Seq(broken, other))

    assertEquals(stored.map(_._id), Seq(
      "hll|2025-03-12|x=1.0", "hll|2025-03-12|x=4.0",
      "bloom|2025-03-12|x=1.0", "bloom|2025-03-12|x=2.0", "bloom|2025-03-12|x=4.0"
    ))
    assertEquals(report.failures, Seq("hll x=2: IllegalStateException: approx broke at x=2.0"))
    assertEquals(stored.filter(_.structure == Structure.Bloom).map(_.metric).distinct, Seq(ErrorMetric.FalsePositiveRate))
  }

  test("an experiment whose exact side fails writes nothing; the next one still runs") {
    val broken           = new FakeExperiment(failExact = true)
    val other            = new FakeExperiment(structure = Structure.Lsh)
    val (report, stored) = run(Seq(broken, other))

    assertEquals(broken.approxCalls, 0)
    assertEquals(report.failures, Seq("hll: IllegalStateException: exact side broke"))
    assertEquals(stored.map(_.structure).distinct, Seq(Structure.Lsh))
  }

  test("a bad experiment is refused before it runs: unknown structure, no settings, a repeated setting, a NaN parameter") {
    val unknown  = new FakeExperiment(structure = "hyperloglog")
    val none     = new FakeExperiment(settings = Seq.empty)
    val repeated = new FakeExperiment(settings = Seq(Map("x" -> 1.0), Map("x" -> 1.0), Map("x" -> 2.0)))
    val nan      = new FakeExperiment(settings = Seq(Map("x" -> Double.NaN)))
    val (report, stored) = run(Seq(unknown, none, repeated, nan))

    assertEquals(stored, Nil)
    assertEquals(Seq(unknown, none, repeated, nan).map(e => e.exactCalls + e.approxCalls).sum, 0)
    assertEquals(report.failures.size, 4)
    assert(report.failures(0).startsWith("hyperloglog: unknown structure 'hyperloglog'"), report.failures(0))
    assertEquals(report.failures(1), "hll: no settings")
    assertEquals(report.failures(2), "hll: the same setting twice")
    assert(report.failures(3).contains("isn't a finite number"), report.failures(3))
  }

  test("a negative memory or a NaN error is a failure, not a document") {
    val negative = new FakeExperiment() {
      override def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Long] = Measured(101L, -5L)
    }
    val nan = new FakeExperiment(structure = Structure.CmsTop10) {
      override def score(approx: Long, exact: Long): Score = Score(Double.NaN)
    }
    val (report, stored) = run(Seq(negative, nan))
    assertEquals(stored, Nil)
    assertEquals(report.failures.size, 6)
    assert(report.failures.head.contains("approx memoryBytes must not be negative"), report.failures.head)
    assert(report.failures.last.contains("error is NaN"), report.failures.last)
  }

  test("each document is written as soon as it is ready; a failed write doesn't stop the rest") {
    val written = mutable.Buffer.empty[String]
    val report = EvalRunner.run(
      Seq(new FakeExperiment()),
      context(),
      repeats = 1,
      write = d => if (d.params("x") == 2.0) throw new RuntimeException("MongoDB down") else written += d._id,
      now = () => now
    )
    assertEquals(written.toList, Seq("hll|2025-03-12|x=1.0", "hll|2025-03-12|x=4.0"))
    assertEquals(report.failures, Seq("hll x=2: RuntimeException: MongoDB down"))
  }

  test("the context's events: only the processed day, cleaned like Q1; raw events keep bots and repeats") {
    val ctx = context(
      star("1", "a/x", "alice", "2025-03-11T23:59:59"),          // the day before
      star("2", "a/x", "bob", "2025-03-12T00:00:00"),            // first second of the day
      star("2", "a/x", "bob", "2025-03-12T00:00:00"),            // the same event id again
      star("3", "a/x", "dependabot[bot]", "2025-03-12T10:00:00"), // a bot
      push("4", "a/y", "carol", "2025-03-12T23:59:59"),          // last second of the day
      fork("5", "a/x", "dave", "2025-03-13T00:00:00")            // the day after
    )
    try {
      assertEquals(ctx.dataset, "2025-03-12")
      assertEquals(ctx.events.collect().map(_.id).sorted.toSeq, Seq("2", "4"))
      assertEquals(ctx.rawEvents.collect().map(_.id).sorted.toSeq, Seq("2", "2", "3", "4"))
      assert(ctx.events.storageLevel.useMemory, "the events are cached")
    } finally ctx.release()
    assert(!ctx.events.storageLevel.useMemory, "release() frees them")
  }

  test("the example experiment runs end to end on a small day") {
    // 5 users in the 10:00 window, 2 in the 10:05 window
    val events = (1 to 5).map(i => push(s"a$i", "a/x", s"user$i", "2025-03-12T10:01:00")) ++
      (1 to 2).map(i => push(s"b$i", "a/x", s"user$i", "2025-03-12T10:06:00"))
    val written = mutable.Buffer.empty[EvalRunDoc]
    val report  = EvalRunner.run(Seq(ExampleExperiment), context(events: _*), 1, written += _, () => now)

    assertEquals(report.failures, Nil)
    assertEquals(written.map(_._id).toList, Seq("hll|2025-03-12|rsd=0.01", "hll|2025-03-12|rsd=0.02", "hll|2025-03-12|rsd=0.05"))
    written.foreach { d =>
      assertEquals(d.error, 0.0) // HLL++ counts tiny sets exactly
      assertEquals(d.extraMetrics("n"), 2.0)
      assert(d.exact.memoryBytes > 0)
    }
    assertEquals(written.map(_.approx.memoryBytes).toList, Seq(13112L, 3280L, 416L)) // p = 14, 12, 9
  }

  test("options: --date, --repeats and structure names") {
    assertEquals(EvalRunner.parse(Nil), EvalRunner.Options())
    assertEquals(
      EvalRunner.parse(Seq("--date=2025-03-11", "--repeats=1", "hll", "bloom")),
      EvalRunner.Options(Some(LocalDate.parse("2025-03-11")), 1, Seq("hll", "bloom"))
    )
    intercept[IllegalArgumentException](EvalRunner.parse(Seq("--repeats=0")))
    intercept[IllegalArgumentException](EvalRunner.parse(Seq("--speed=2")))
  }

  test("choosing experiments by structure; an unregistered one stops the job") {
    val hll   = new FakeExperiment()
    val bloom = new FakeExperiment(structure = Structure.Bloom)
    assertEquals(EvalRunner.choose(Seq(hll, bloom), Nil), Seq(hll, bloom))
    assertEquals(EvalRunner.choose(Seq(hll, bloom), Seq("bloom")), Seq(bloom))
    val e = intercept[IllegalArgumentException](EvalRunner.choose(Seq(hll), Seq("lsh")))
    assert(e.getMessage.contains("No experiment for lsh; registered: hll"), e.getMessage)
  }

  test("FR-010 check: every structure needs at least 3 stored settings") {
    val stored = (1 to 3).map(i => EvalDocs.doc(Structure.Hll, Map("x" -> i.toDouble), 0.01, 100)) :+
      EvalDocs.doc(Structure.Bloom, Map("fpp" -> 0.01), 0.01, 100)
    val warnings = EvalRunner.tooFewSettings(stored)
    assertEquals(warnings.size, 4) // bloom (1), cms_star_farm, cms_top10 and lsh (0); hll is complete
    assert(warnings.exists(_.startsWith("eval_runs has 1 settings of bloom")), warnings.mkString("\n"))
    assert(!warnings.exists(_.contains(" of hll")))
  }

  test("formatting: settings, numbers and sizes") {
    assertEquals(EvalRunner.setting(Map("epsilon" -> 0.001, "delta" -> 0.01)), "epsilon=0.001, delta=0.01")
    assertEquals(EvalRunner.setting(Map("bands" -> 16.0, "rows" -> 8.0)), "bands=16, rows=8")
    assertEquals(EvalRunner.bytes(416), "416 B")
    assertEquals(EvalRunner.bytes(13112), "12.8 KB")
    assertEquals(EvalRunner.bytes(2202009), "2.1 MB")
    assertEquals(EvalRunner.timed(3)(42)._1, 42) // the last run's result
  }
}
