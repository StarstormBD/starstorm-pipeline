package starstorm.batch.eval

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.LocalDate
import java.util.Locale

import starstorm.common.config.StarStormConfig
import starstorm.common.model.{ErrorMetric, EvalRunDoc, Structure}

/** F8 charts for the report (STA-11): reads `eval_runs` and writes, for one dataset,
  *  - `<structure>.svg`: error against memory, one point per setting, plus the exact answer;
  *  - `accuracy.md`: every run as a table (the numbers behind the charts) with the charts linked.
  *
  * {{{
  *   sbt "batch/runMain starstorm.batch.eval.EvalCharts"                                 replay.date, into data/accuracy/
  *   sbt "batch/runMain starstorm.batch.eval.EvalCharts --date=2025-03-12 --out=charts"
  * }}}
  *
  * Plain JVM (no Spark): it only reads MongoDB. SVG opens in any browser and goes into Word, Google Docs or
  * LaTeX (after a conversion) as is.
  */
object EvalCharts {

  val DefaultOut = "data/accuracy"

  def main(args: Array[String]): Unit = {
    val config = StarStormConfig.load()
    var day    = LocalDate.parse(config.replay.date)
    var out    = Paths.get(DefaultOut)
    args.foreach {
      case a if a.startsWith("--date=") => day = LocalDate.parse(a.stripPrefix("--date="))
      case a if a.startsWith("--out=")  => out = Paths.get(a.stripPrefix("--out="))
      case a                            => throw new IllegalArgumentException(s"Unknown argument $a; expected --date=YYYY-MM-DD or --out=DIR")
    }

    val store = EvalRunsStore.open(config.mongo)
    val docs  = try store.forDataset(day.toString) finally store.close()
    require(docs.nonEmpty, s"No eval_runs documents for $day in ${config.mongo.database}. Run EvalRunner first.")

    Files.createDirectories(out)
    val files = write(out, day.toString, docs)
    // printed, not logged: with no Spark session log4j2 keeps its ERROR-only default and INFO lines vanish
    println(s"Wrote ${files.size} files to ${out.toAbsolutePath}: ${files.map(_.getFileName).mkString(", ")}")
    EvalRunner.tooFewSettings(docs).foreach(w => System.err.println(s"Warning: $w"))
  }

  /** Writes one SVG per structure and `accuracy.md` into `dir`. Returns the files written. */
  def write(dir: Path, dataset: String, docs: Seq[EvalRunDoc]): Seq[Path] = {
    val byStructure = ordered(docs.groupBy(_.structure))
    val charts = byStructure.map { case (structure, runs) =>
      save(dir.resolve(s"$structure.svg"), svg(structure, dataset, runs))
    }
    charts :+ save(dir.resolve("accuracy.md"), markdown(dataset, docs))
  }

  private[batch] def save(file: Path, text: String): Path =
    Files.write(file, text.getBytes(StandardCharsets.UTF_8))

  /** Structures in the order of the contract (hll, cms_top10, cms_star_farm, bloom, lsh), unknown ones last. */
  private def ordered(groups: Map[String, Seq[EvalRunDoc]]): Seq[(String, Seq[EvalRunDoc])] = {
    val order = Seq(Structure.Hll, Structure.CmsTop10, Structure.CmsStarFarm, Structure.Bloom, Structure.Lsh)
    groups.toSeq.sortBy { case (s, _) => (order.indexOf(s) match { case -1 => order.size; case i => i }, s) }
  }

  // ---------------------------------------------------------------------------------------------
  // Words

  val Titles: Map[String, String] = Map(
    Structure.Hll         -> "HyperLogLog: distinct users per window",
    Structure.CmsTop10    -> "Count-Min Sketch: top 10 repos per window",
    Structure.CmsStarFarm -> "Count-Min Sketch: stars per account (star farms)",
    Structure.Bloom       -> "Bloom filter: already enriched?",
    Structure.Lsh         -> "LSH: similar repos"
  )

  val MetricNames: Map[String, String] = Map(
    ErrorMetric.RelativeError     -> "Relative error",
    ErrorMetric.Top10Overlap      -> "Top-10 overlap (out of 10)",
    ErrorMetric.CountError        -> "Relative count error",
    ErrorMetric.FalsePositiveRate -> "False-positive rate",
    ErrorMetric.RecallAt10        -> "Recall@10"
  )

  /** Metrics shown as a percentage. */
  private val Percent = Set(ErrorMetric.RelativeError, ErrorMetric.CountError, ErrorMetric.FalsePositiveRate, ErrorMetric.RecallAt10)

  /** The value the exact answer gets: 10 of 10 for the overlap, 100% recall, no error for the rest. */
  def exactValue(metric: String): Double = metric match {
    case ErrorMetric.Top10Overlap => 10.0
    case ErrorMetric.RecallAt10   => 1.0
    case _                        => 0.0
  }

  /** An error value as shown: "1.58%", "84.0%", "100%", "9.60"; under 1% with 3 significant digits ("0.996%",
    * "0.0919%"), so a rate just under a 1% target doesn't read as "1.00%".
    */
  def value(metric: String, v: Double): String =
    if (Percent(metric)) {
      val pct = v * 100
      if (pct == 0 || pct == 100) s"${pct.toLong}%"
      else if (math.abs(pct) >= 10) "%.1f%%".formatLocal(Locale.ROOT, pct)
      else if (math.abs(pct) >= 1) "%.2f%%".formatLocal(Locale.ROOT, pct)
      else "%.3g%%".formatLocal(Locale.ROOT, pct)
    } else "%.2f".formatLocal(Locale.ROOT, v)

  /** Extra measures given in the error's own unit: summary statistics of the per-item errors. */
  private val SummaryStats = Set("p50", "p95", "max", "min")

  /** An extra measure as shown. In the error's unit ([[value]]): the summary statistics (p50, p95, max, min)
    * and shares or rates, named so by ending in "pct", "rate" or "fpp" ("within2pct 82.0%", "expected_fpp
    * 1.00%"). Anything else is a plain number: counts and sizes ("n 285", "bits 479296", "misclassified 0"),
    * and shares of a metric that isn't a percentage ("atLeast9 0.917").
    */
  def extraValue(metric: String, key: String, v: Double): String =
    if (SummaryStats(key) || Seq("pct", "rate", "fpp").exists(key.toLowerCase(Locale.ROOT).endsWith)) value(metric, v)
    else if (v == math.rint(v)) EvalRunner.number(v)
    else "%.3g".formatLocal(Locale.ROOT, v)

  // ---------------------------------------------------------------------------------------------
  // Table

  /** Every run of the dataset as a Markdown table, by structure, then by approximate memory. */
  def markdown(dataset: String, docs: Seq[EvalRunDoc]): String = {
    val sb = new StringBuilder
    sb ++= s"# Accuracy runs on $dataset\n\n"
    sb ++= "Approximate structure against the exact answer, one row per parameter setting (`eval_runs`). "
    sb ++= "Times are the median of the runs; memory is what each side needs to give its answer.\n\n"
    ordered(docs.groupBy(_.structure)).foreach { case (structure, runs) =>
      val metric = runs.head.metric
      val better = if (Experiment.HigherIsBetter(metric)) "higher is better" else "lower is better"
      sb ++= s"## ${Titles.getOrElse(structure, structure)}\n\n"
      sb ++= s"![${Titles.getOrElse(structure, structure)}]($structure.svg)\n\n"
      sb ++= s"Error: ${MetricNames.getOrElse(metric, metric).toLowerCase(Locale.ROOT)} ($better).\n\n"
      sb ++= "| Setting | Error | Other measures | Approx. memory | Approx. time | Exact memory | Exact time |\n"
      sb ++= "|---|---:|---|---:|---:|---:|---:|\n"
      runs.sortBy(_.approx.memoryBytes).foreach { d =>
        val other = d.extraMetrics.toSeq.sortBy(_._1).map { case (k, v) => s"$k ${extraValue(metric, k, v)}" }.mkString(", ")
        sb ++= s"| ${EvalRunner.setting(sortedParams(d))} | ${value(metric, d.error)} | $other | " +
          s"${EvalRunner.bytes(d.approx.memoryBytes)} | ${d.approx.timeMs} ms | " +
          s"${EvalRunner.bytes(d.exact.memoryBytes)} | ${d.exact.timeMs} ms |\n"
      }
      sb ++= "\n"
    }
    sb.toString
  }

  private def sortedParams(d: EvalRunDoc): scala.collection.immutable.ListMap[String, Double] =
    scala.collection.immutable.ListMap(d.params.toSeq.sortBy(_._1): _*)

  // ---------------------------------------------------------------------------------------------
  // Chart

  private val Width  = 640
  private val Height = 420
  private val Left   = 76.0
  private val Right  = 608.0
  private val Top    = 92.0
  private val Bottom = 352.0

  /** Error against memory for one structure: the approximate settings as a line of points (log memory
    * scale), and the exact answer as a hollow grey point at its memory. One series, so no legend: the
    * points carry their setting as a label, and each has a tooltip.
    */
  def svg(structure: String, dataset: String, runs: Seq[EvalRunDoc]): String = {
    require(runs.nonEmpty, s"no runs of $structure")
    val metric   = runs.head.metric
    val points   = runs.sortBy(_.approx.memoryBytes)
    val exact    = runs.maxBy(_.runAt.toEpochMilli).exact // the latest run's exact side
    val title    = Titles.getOrElse(structure, structure)
    val better   = if (Experiment.HigherIsBetter(metric)) "higher is better" else "lower is better"
    val exactVal = exactValue(metric)

    val x = MemoryScale((points.map(_.approx.memoryBytes) :+ exact.memoryBytes).map(b => math.max(b, 1L).toDouble), Left, Right)
    val y = ValueScale(metric, points.map(_.error) :+ exactVal, Bottom, Top)

    val sb = new StringBuilder
    sb ++= s"""<svg xmlns="http://www.w3.org/2000/svg" width="$Width" height="$Height" viewBox="0 0 $Width $Height" role="img" aria-labelledby="t d">\n"""
    sb ++= s"""<title id="t">${esc(title)}</title>\n"""
    sb ++= s"""<desc id="d">${esc(MetricNames.getOrElse(metric, metric))} against memory on $dataset, ${points.size} settings and the exact answer.</desc>\n"""
    sb ++= Style
    sb ++= s"""<rect class="bg" width="$Width" height="$Height"/>\n"""
    sb ++= s"""<text class="ink title" x="$Left" y="32">${esc(title)}</text>\n"""
    sb ++= s"""<text class="muted" x="$Left" y="54">${esc(MetricNames.getOrElse(metric, metric))} against memory, $better · $dataset · ${points.size} settings</text>\n"""
    sb ++= s"""<text class="muted" x="$Left" y="72">Exact answer: ${EvalRunner.bytes(exact.memoryBytes)}, ${exact.timeMs} ms</text>\n"""

    // grid and y axis
    y.ticks.foreach { t =>
      val py = f(y(t))
      sb ++= s"""<line class="grid" x1="$Left" x2="$Right" y1="$py" y2="$py"/>\n"""
      sb ++= s"""<text class="muted" x="${f(Left - 8)}" y="${f(y(t) + 4)}" text-anchor="end">${esc(y.label(t))}</text>\n"""
    }
    sb ++= s"""<text class="muted" transform="translate(18 ${f((Top + Bottom) / 2)}) rotate(-90)" text-anchor="middle">${esc(MetricNames.getOrElse(metric, metric))}</text>\n"""

    // x axis
    sb ++= s"""<line class="axis" x1="$Left" x2="$Right" y1="$Bottom" y2="$Bottom"/>\n"""
    x.ticks.foreach { t =>
      val px = f(x(t))
      sb ++= s"""<line class="axis" x1="$px" x2="$px" y1="$Bottom" y2="${f(Bottom + 5)}"/>\n"""
      sb ++= s"""<text class="muted" x="$px" y="${f(Bottom + 20)}" text-anchor="middle">${esc(x.label(t))}</text>\n"""
    }
    sb ++= s"""<text class="muted" x="${f((Left + Right) / 2)}" y="${f(Bottom + 44)}" text-anchor="middle">Memory (log scale)</text>\n"""

    // the approximate settings: a 2px line, then points with a surface ring, labels and tooltips
    val xy = points.map(d => (x(math.max(d.approx.memoryBytes, 1L).toDouble), y(d.error)))
    if (xy.size > 1)
      sb ++= s"""<polyline class="series" fill="none" stroke-width="2" stroke-linejoin="round" points="${xy.map { case (a, b) => s"${f(a)},${f(b)}" }.mkString(" ")}"/>\n"""
    points.zip(xy).foreach { case (d, (px, py)) =>
      val tip = s"${EvalRunner.setting(sortedParams(d))}: ${value(metric, d.error)}, ${EvalRunner.bytes(d.approx.memoryBytes)}, ${d.approx.timeMs} ms"
      sb ++= s"""<g><title>${esc(tip)}</title><circle class="dot" cx="${f(px)}" cy="${f(py)}" r="5" stroke-width="2"/></g>\n"""
      // beside the point, on the side away from the line: a falling error line leaves the upper right free,
      // a rising score line the lower right
      sb ++= sideLabel(px, py, EvalRunner.setting(sortedParams(d)), "ink small", above = !Experiment.HigherIsBetter(metric))
    }

    // the exact answer
    val (ex, ey) = (x(math.max(exact.memoryBytes, 1L).toDouble), y(exactVal))
    sb ++= s"""<g><title>${esc(s"exact: ${value(metric, exactVal)}, ${EvalRunner.bytes(exact.memoryBytes)}, ${exact.timeMs} ms")}</title>"""
    sb ++= s"""<circle class="exact" cx="${f(ex)}" cy="${f(ey)}" r="5" stroke-width="2"/></g>\n"""
    sb ++= pointLabel(ex, ey, "exact", "muted small")

    sb ++= "</svg>\n"
    sb.toString
  }

  /** About 11 px system-ui. */
  private[batch] def textWidth(text: String): Double = text.length * 6.2

  /** A label 10 px above the point (below it near the top), kept inside the plot. */
  private def pointLabel(px: Double, py: Double, text: String, cls: String): String = {
    val width  = textWidth(text)
    val anchor = if (px - width / 2 < Left) "start" else if (px + width / 2 > Right) "end" else "middle"
    val lx     = anchor match { case "start" => px - 6; case "end" => px + 6; case _ => px }
    val ly     = if (py - 12 < Top) py + 20 else py - 10
    s"""<text class="$cls" x="${f(lx)}" y="${f(ly)}" text-anchor="$anchor">${esc(text)}</text>\n"""
  }

  /** A label to the upper right (`above`) or lower right of the point; to the left when it would leave the
    * plot, and flipped when it would cross the top or the bottom.
    */
  private def sideLabel(px: Double, py: Double, text: String, cls: String, above: Boolean): String = {
    val right = px + 9 + textWidth(text) <= Right
    val lx    = if (right) px + 9 else px - 9
    val up    = if (above) py - 8 - 11 >= Top else py + 16 > Bottom
    val ly    = if (up) py - 8 else py + 16
    s"""<text class="$cls" x="${f(lx)}" y="${f(ly)}" text-anchor="${if (right) "start" else "end"}">${esc(text)}</text>\n"""
  }

  private[batch] val Style =
    """<style>
      |text{font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;font-size:12px}
      |.title{font-size:16px;font-weight:600}.small{font-size:11px}
      |.bg{fill:#ffffff}.ink{fill:#191919}.muted{fill:#666666}
      |.grid{stroke:#e5e5e5;stroke-width:1}.axis{stroke:#999999;stroke-width:1}
      |.series{stroke:#257de0}.dot{fill:#257de0;stroke:#ffffff}.exact{fill:#ffffff;stroke:#666666}
      |@media (prefers-color-scheme:dark){
      |.bg{fill:#191919}.ink{fill:#efefef}.muted{fill:#9c9c9c}.grid{stroke:#383838}.axis{stroke:#666666}
      |.series{stroke:#338ced}.dot{fill:#338ced;stroke:#191919}.exact{fill:#191919;stroke:#9c9c9c}}
      |</style>
      |""".stripMargin

  private[batch] def f(v: Double): String = "%.1f".formatLocal(Locale.ROOT, v)

  private[batch] def esc(s: String): String =
    s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")

  /** Log scale for bytes, with ticks at 1, 10 and 100 of each binary unit (1 KB, 10 KB, 100 KB, 1 MB …). */
  final case class MemoryScale(values: Seq[Double], from: Double, to: Double) {
    private val all: Seq[Double] =
      for { unit <- 0 to 4; m <- Seq(1.0, 10.0, 100.0) } yield m * math.pow(1024, unit)
    private val lo0 = all.filter(_ <= values.min).lastOption.getOrElse(all.head)
    private val hi0 = all.find(_ >= values.max).getOrElse(all.last)
    val (lo, hi) = if (hi0 > lo0) (lo0, hi0) else (lo0, all.find(_ > lo0).getOrElse(lo0 * 10))
    val ticks: Seq[Double] = all.filter(t => t >= lo && t <= hi)

    def apply(v: Double): Double =
      from + (math.log10(v) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (to - from)

    def label(t: Double): String = {
      val unit = (0 to 4).reverse.find(u => t >= math.pow(1024, u)).getOrElse(0)
      s"${(t / math.pow(1024, unit)).round} ${Seq("B", "KB", "MB", "GB", "TB")(unit)}"
    }
  }

  /** Linear scale from 0 for the error: 0 to 10 for the overlap, 0 to 100% for recall, otherwise 0 to a round
    * number above the largest error.
    */
  final case class ValueScale(metric: String, values: Seq[Double], from: Double, to: Double) {
    val (max, step) = metric match {
      case ErrorMetric.Top10Overlap => (10.0, 2.0)
      case ErrorMetric.RecallAt10   => (1.0, 0.25)
      case _ =>
        val top  = values.max
        val step = if (top <= 0) 0.0025 else niceStep(top / 4)
        (math.max(step, math.ceil(top / step - 1e-9) * step), step)
    }
    val ticks: Seq[Double] = (0 to math.round(max / step).toInt).map(_ * step)

    def apply(v: Double): Double = from + v / max * (to - from)

    def label(t: Double): String =
      if (!Percent(metric)) EvalRunner.number(t)
      else {
        // as many decimals as the step needs: 2.5% steps show "2.5%", 1% steps "1%"
        val stepPct  = step * 100
        val decimals = (0 to 3).find { d => val s = stepPct * math.pow(10, d); math.abs(s - math.rint(s)) < 1e-6 }.getOrElse(3)
        s"%.${decimals}f%%".formatLocal(Locale.ROOT, t * 100)
      }
  }

  /** 1, 2, 2.5 or 5 times a power of ten, the smallest at or above `raw`. */
  def niceStep(raw: Double): Double = {
    val mag = math.pow(10, math.floor(math.log10(raw)))
    Seq(1.0, 2.0, 2.5, 5.0, 10.0).map(_ * mag).find(_ >= raw * (1 - 1e-9)).get
  }
}
