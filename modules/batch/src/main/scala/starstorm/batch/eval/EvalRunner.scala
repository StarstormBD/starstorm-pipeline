package starstorm.batch.eval

import java.time.{Instant, LocalDate}
import java.time.temporal.ChronoUnit
import java.util.Locale

import scala.util.control.NonFatal

import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.model.{Cost, EvalRunDoc}
import starstorm.common.mongo.{Collections, Ids}
import starstorm.streaming.windows.WindowsJob

/** F8 accuracy runs (STA-11; FR-010, US5; ERD §6.2, §7): for every [[Experiment]] in [[Experiments.All]],
  * the exact answer once, then the approximate answer at each setting, each compared with the exact one
  * for error, memory and time. One `eval_runs` document per structure and setting.
  *
  * {{{
  *   sbt "batch/runMain starstorm.batch.eval.EvalRunner"                         all experiments, on replay.date
  *   sbt "batch/runMain starstorm.batch.eval.EvalRunner hll cms_top10"           only these structures
  *   sbt "batch/runMain starstorm.batch.eval.EvalRunner --date=2025-03-12 --repeats=1"
  *   docker compose --profile batch run --rm batch-eval                         in Docker (spark-submit)
  *   sbt "batch/runMain starstorm.batch.eval.EvalCharts"                        then the charts
  * }}}
  *
  * Options:
  *  - `--date=YYYY-MM-DD`: the processed day, read from `starstorm.replay.dataDir`; default `starstorm.replay.date`
  *  - `--repeats=N`: run each side N times and keep the median time (default 3); the first run of a JVM is
  *    slower (class loading, JIT), so one run would favour whichever side goes second
  *  - structure names: run only those experiments
  *
  * Run it after the test replay. Rerunning replaces each setting's document. An experiment that fails is
  * logged and skipped; the others still run, and the job ends with an error that names the failures.
  */
object EvalRunner {

  private val log = LoggerFactory.getLogger(getClass)

  final case class Options(day: Option[LocalDate] = None, repeats: Int = 3, structures: Seq[String] = Seq.empty)

  /** What a run wrote, and what failed: "<structure>: <reason>" or "<structure> <setting>: <reason>". */
  final case class Report(written: Seq[EvalRunDoc], failures: Seq[String])

  def main(args: Array[String]): Unit = runJob(args, Experiments.All)

  /** The job with `registered` as the experiments (tests run it with an example experiment). */
  def runJob(args: Seq[String], registered: Seq[Experiment]): Unit = {
    val options     = parse(args)
    val config      = StarStormConfig.load()
    val day         = options.day.getOrElse(LocalDate.parse(config.replay.date))
    val experiments = choose(registered, options.structures)
    if (experiments.isEmpty) {
      // printed: before Spark starts, log4j2 may still be on its ERROR-only default (sbt runMain)
      System.err.println("No experiments in Experiments.All yet: nothing to run. Each structure's owner adds theirs (see Experiment).")
      return
    }

    val store = EvalRunsStore.open(config.mongo)
    try {
      val spark = WindowsJob.session("batch-eval")
      val ctx   = EvalContext.forDay(spark, config, day)
      try {
        log.info(
          s"Accuracy runs on $day: ${experiments.map(_.structure).mkString(", ")}; each side run ${options.repeats}x, median time"
        )
        val report = run(experiments, ctx, options.repeats, store.save)
        log.info(s"Wrote ${report.written.size} documents to ${Collections.EvalRuns}:\n" + summary(report.written))
        tooFewSettings(store.forDataset(ctx.dataset)).foreach(log.warn)
        if (report.failures.nonEmpty)
          throw new IllegalStateException(s"${report.failures.size} accuracy runs failed:\n  " + report.failures.mkString("\n  "))
      } finally {
        ctx.release()
        spark.stop()
      }
    } finally store.close()
  }

  /** Runs every experiment and passes each document to `write` as soon as it is ready, so a failure later on
    * keeps what was already written.
    */
  def run(
      experiments: Seq[Experiment],
      ctx: EvalContext,
      repeats: Int,
      write: EvalRunDoc => Unit,
      now: () => Instant = () => Instant.now()
  ): Report = {
    require(repeats >= 1, s"repeats must be at least 1, was $repeats")
    val results = experiments.map(e => runExperiment(e, ctx, repeats, write, now))
    Report(results.flatMap(_.written), results.flatMap(_.failures))
  }

  private def runExperiment(
      e: Experiment,
      ctx: EvalContext,
      repeats: Int,
      write: EvalRunDoc => Unit,
      now: () => Instant
  ): Report = {
    val name     = Option(e.structure).getOrElse("?")
    val problems = Experiment.problems(e)
    if (problems.nonEmpty) Report(Nil, Seq(s"$name: ${problems.mkString("; ")}"))
    else {
      if (e.settings.size < Experiment.MinSettings)
        log.warn(s"$name has ${e.settings.size} settings; FR-010 needs at least ${Experiment.MinSettings}")
      attempt(name) {
        val prepareStarted = System.nanoTime()
        e.prepare(ctx) // shared by both sides, not timed
        log.info(s"$name prepared in ${math.round((System.nanoTime() - prepareStarted) / 1e6)} ms (not counted)")
        val (exact, exactMs) = timed(repeats)(e.exact(ctx))
        requireMemory(exact.memoryBytes, "exact")
        log.info(s"$name exact: ${bytes(exact.memoryBytes)}, $exactMs ms")

        val outcomes = e.settings.map { params =>
          attempt(s"$name ${setting(params)}") {
            val (approx, approxMs) = timed(repeats)(e.approx(ctx, params))
            requireMemory(approx.memoryBytes, "approx")
            val score = e.score(approx.answer, exact.answer)
            require(!score.error.isNaN && !score.error.isInfinite, s"error is ${score.error}")
            val doc = EvalRunDoc(
              _id = Ids.evalRun(e.structure, ctx.dataset, params),
              structure = e.structure,
              params = params,
              metric = e.metric,
              error = score.error,
              extraMetrics = score.extraMetrics,
              approx = Cost(approx.memoryBytes, approxMs),
              exact = Cost(exact.memoryBytes, exactMs),
              dataset = ctx.dataset,
              runAt = now().truncatedTo(ChronoUnit.MILLIS) // BSON dates keep milliseconds
            )
            write(doc)
            log.info(line(doc))
            Report(Seq(doc), Nil)
          }
        }
        Report(outcomes.flatMap(_.written), outcomes.flatMap(_.failures))
      }
    }
  }

  /** Runs `body`, turning an exception into a failure named `what` (the stack trace goes to the log). */
  private def attempt(what: String)(body: => Report): Report =
    try body
    catch {
      case NonFatal(ex) =>
        log.error(s"$what failed", ex)
        Report(Nil, Seq(s"$what: ${ex.getClass.getSimpleName}: ${ex.getMessage}"))
    }

  /** Runs `f` `repeats` times; the last result and the median wall-clock time in milliseconds. A GC first,
    * so garbage from the run before isn't collected during this one.
    */
  def timed[A](repeats: Int)(f: => A): (A, Long) = {
    val runs = (1 to repeats).map { _ =>
      System.gc()
      val started = System.nanoTime()
      val result  = f
      (result, System.nanoTime() - started)
    }
    val nanos = runs.map(_._2).sorted
    (runs.last._1, math.round(nanos(nanos.size / 2) / 1e6))
  }

  private def requireMemory(memoryBytes: Long, side: String): Unit =
    require(memoryBytes >= 0, s"$side memoryBytes must not be negative, was $memoryBytes")

  /** `args` → [[Options]]; a bad option stops with a message. */
  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) {
      case (o, a) if a.startsWith("--date=")    => o.copy(day = Some(LocalDate.parse(a.stripPrefix("--date="))))
      case (o, a) if a.startsWith("--repeats=") =>
        val n = a.stripPrefix("--repeats=").toInt
        require(n >= 1, s"--repeats must be at least 1, was $n")
        o.copy(repeats = n)
      case (_, a) if a.startsWith("--")         => throw new IllegalArgumentException(s"Unknown option $a; expected --date=YYYY-MM-DD or --repeats=N")
      case (o, a)                               => o.copy(structures = o.structures :+ a)
    }

  /** The experiments to run: all, or only those of the named structures (each must have one). */
  def choose(all: Seq[Experiment], structures: Seq[String]): Seq[Experiment] =
    if (structures.isEmpty) all
    else {
      val unknown    = structures.filterNot(s => all.exists(_.structure == s))
      val registered = if (all.isEmpty) "none yet" else all.map(_.structure).mkString(", ")
      require(unknown.isEmpty, s"No experiment for ${unknown.mkString(", ")}; registered: $registered")
      all.filter(e => structures.contains(e.structure))
    }

  /** A warning for each structure with fewer than [[Experiment.MinSettings]] settings stored (FR-010). */
  def tooFewSettings(stored: Seq[EvalRunDoc]): Seq[String] =
    Experiment.MetricOf.keys.toSeq.sorted.flatMap { structure =>
      val n = stored.count(_.structure == structure)
      if (n >= Experiment.MinSettings) None
      else Some(s"eval_runs has $n settings of $structure; FR-010 needs at least ${Experiment.MinSettings}")
    }

  /** "epsilon=0.001, delta=0.01" in the order the experiment gave them; whole numbers without ".0". */
  def setting(params: Map[String, Double]): String =
    params.map { case (k, v) => s"$k=${number(v)}" }.mkString(", ")

  def number(v: Double): String =
    if (v == math.rint(v) && math.abs(v) < 1e15) v.toLong.toString else v.toString

  /** 2,048 → "2.0 KB"; binary units, as memory is usually given. */
  def bytes(n: Long): String = {
    val units = Seq("B", "KB", "MB", "GB")
    val (value, unit) = units.tail.foldLeft((n.toDouble, units.head)) {
      case ((v, u), next) => if (v >= 1024) (v / 1024, next) else (v, u)
    }
    if (unit == "B") s"$n B" else "%.1f %s".formatLocal(Locale.ROOT, value, unit)
  }

  private def line(d: EvalRunDoc): String = {
    val extras = d.extraMetrics.toSeq.sortBy(_._1).map { case (k, v) => s"$k ${fmt(v)}" }.mkString(", ")
    s"${d.structure} ${setting(d.params)}: ${d.metric} ${fmt(d.error)}" + (if (extras.isEmpty) "" else s" ($extras)") +
      s" | approx ${bytes(d.approx.memoryBytes)}, ${d.approx.timeMs} ms | exact ${bytes(d.exact.memoryBytes)}, ${d.exact.timeMs} ms"
  }

  private def summary(docs: Seq[EvalRunDoc]): String =
    if (docs.isEmpty) "  (none)" else docs.map(d => "  " + line(d)).mkString("\n")

  private def fmt(v: Double): String = "%.4g".formatLocal(Locale.ROOT, v)
}
