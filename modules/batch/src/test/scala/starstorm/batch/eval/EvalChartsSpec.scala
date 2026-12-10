package starstorm.batch.eval

import java.nio.file.Files

import scala.collection.JavaConverters._

import starstorm.common.model.{ErrorMetric, Structure}

import EvalDocs.doc

/** The error-vs-memory charts and the table (F8, US5). */
class EvalChartsSpec extends munit.FunSuite {

  private val hll = Seq(
    doc(Structure.Hll, Map("rsd" -> 0.05), 0.032, 416, extra = Map("p95" -> 0.06, "n" -> 285)),
    doc(Structure.Hll, Map("rsd" -> 0.01), 0.008, 13112),
    doc(Structure.Hll, Map("rsd" -> 0.02), 0.016, 3280)
  )

  test("one SVG per structure: a point per setting with its label and tooltip, and the exact answer") {
    val svg = EvalCharts.svg(Structure.Hll, "2025-03-12", hll)
    assert(svg.startsWith("<svg xmlns=\"http://www.w3.org/2000/svg\""))
    assert(svg.contains("HyperLogLog: distinct users per window"))
    assert(svg.contains("Relative error against memory, lower is better · 2025-03-12 · 3 settings"))
    assert(svg.contains("Exact answer: 1.9 MB, 950 ms"))
    assertEquals("<circle class=\"dot\"".r.findAllIn(svg).size, 3)
    assertEquals("<circle class=\"exact\"".r.findAllIn(svg).size, 1)
    Seq("rsd=0.01", "rsd=0.02", "rsd=0.05", "exact").foreach(l => assert(svg.contains(s">$l</text>"), l))
    assert(svg.contains("<title>rsd=0.02: 1.60%, 3.2 KB, 120 ms</title>"))
    assert(svg.contains("prefers-color-scheme:dark"))
    assert(svg.contains("<polyline"))
  }

  test("the line goes through the settings in order of memory") {
    val svg    = EvalCharts.svg(Structure.Hll, "2025-03-12", hll)
    val points = "points=\"([^\"]+)\"".r.findFirstMatchIn(svg).get.group(1).split(' ').map(_.split(',').map(_.toDouble))
    val xs     = points.map(_(0)).toSeq
    assertEquals(xs, xs.sorted)
    // more memory, less error: y (downwards in SVG) grows along the line
    val ys = points.map(_(1)).toSeq
    assertEquals(ys, ys.sorted)
  }

  test("memory axis: log scale with ticks at 1, 10, 100 of a binary unit, covering every point") {
    val x = EvalCharts.MemoryScale(Seq(416.0, 13112.0, 2000000.0), 0, 600)
    assertEquals(x.ticks.map(x.label), Seq("100 B", "1 KB", "10 KB", "100 KB", "1 MB", "10 MB"))
    assertEqualsDouble(x(x.lo), 0, 1e-9)
    assertEqualsDouble(x(x.hi), 600, 1e-9)
    assert(x(416) < x(13112) && x(13112) < x(2000000))
    // one value still gets a range
    val single = EvalCharts.MemoryScale(Seq(1024.0), 0, 600)
    assert(single.hi > single.lo)
  }

  test("error axis: from 0 to a round number; 0 to 10 for the overlap; 0 to 100% for recall") {
    val rel = EvalCharts.ValueScale(ErrorMetric.RelativeError, Seq(0.032, 0.0), 300, 0)
    assertEquals(rel.ticks.map(rel.label), Seq("0%", "1%", "2%", "3%", "4%"))
    val fpr = EvalCharts.ValueScale(ErrorMetric.FalsePositiveRate, Seq(0.049, 0.0102, 0.0), 300, 0)
    assertEquals(fpr.ticks.map(fpr.label), Seq("0%", "2%", "4%", "6%"))
    val quarter = EvalCharts.ValueScale(ErrorMetric.FalsePositiveRate, Seq(0.09, 0.0), 300, 0) // steps of 2.5%
    assertEquals(quarter.ticks.map(quarter.label), Seq("0.0%", "2.5%", "5.0%", "7.5%", "10.0%"))
    val overlap = EvalCharts.ValueScale(ErrorMetric.Top10Overlap, Seq(7.4, 10.0), 300, 0)
    assertEquals(overlap.ticks.map(overlap.label), Seq("0", "2", "4", "6", "8", "10"))
    val recall = EvalCharts.ValueScale(ErrorMetric.RecallAt10, Seq(0.58, 1.0), 300, 0)
    assertEquals(recall.ticks.map(recall.label), Seq("0%", "25%", "50%", "75%", "100%"))
    val zero = EvalCharts.ValueScale(ErrorMetric.FalsePositiveRate, Seq(0.0, 0.0), 300, 0)
    assert(zero.ticks.size > 1, "all-zero errors still get an axis")
    assertEqualsDouble(EvalCharts.niceStep(0.008), 0.01, 1e-15)
    assertEqualsDouble(EvalCharts.niceStep(0.012), 0.02, 1e-15)
    assertEqualsDouble(EvalCharts.niceStep(0.0225), 0.025, 1e-15)
  }

  test("higher-is-better metrics say so, and the exact point sits at the perfect score") {
    val lsh = Seq(
      doc(Structure.Lsh, Map("bands" -> 8.0, "rows" -> 16.0), 0.58, 4000000, exactBytes = 77000000),
      doc(Structure.Lsh, Map("bands" -> 16.0, "rows" -> 8.0), 0.84, 7000000, exactBytes = 77000000)
    )
    val svg = EvalCharts.svg(Structure.Lsh, "2025-03-12", lsh)
    assert(svg.contains("Recall@10 against memory, higher is better"))
    assert(svg.contains("<title>exact: 100%, 73.4 MB, 950 ms</title>"))
    assert(svg.contains(">bands=16, rows=8</text>"))
  }

  test("text is escaped") {
    val svg = EvalCharts.svg("odd<&>", "2025-03-12", Seq(doc(Structure.Hll, Map("a<b" -> 1.0), 0.01, 100, metric = ErrorMetric.RelativeError)))
    assert(svg.contains("odd&lt;&amp;&gt;"))
    assert(svg.contains("a&lt;b=1"))
    assert(!svg.contains("a<b"))
  }

  test("accuracy.md: one table per structure, rows by memory, with the charts linked") {
    val bloom = Seq(
      doc(Structure.Bloom, Map("fpp" -> 0.01, "n" -> 50000.0), 0.0102, 59907),
      doc(Structure.Bloom, Map("fpp" -> 0.05, "n" -> 50000.0), 0.049, 38970)
    )
    val md = EvalCharts.markdown("2025-03-12", bloom ++ hll)
    assert(md.startsWith("# Accuracy runs on 2025-03-12"))
    assert(md.indexOf("## HyperLogLog") < md.indexOf("## Bloom filter"), "structures in contract order")
    assert(md.contains("![HyperLogLog: distinct users per window](hll.svg)"))
    assert(md.contains("Error: false-positive rate (lower is better)."))
    assertEquals(
      md.linesIterator.find(_.startsWith("| rsd=0.05")).getOrElse(""),
      "| rsd=0.05 | 3.20% | n 285, p95 6.00% | 416 B | 120 ms | 1.9 MB | 950 ms |"
    )
    assert(md.contains("| fpp=0.05, n=50000 | 4.90% |"))
    assert(md.indexOf("rsd=0.05") < md.indexOf("rsd=0.02") && md.indexOf("rsd=0.02") < md.indexOf("rsd=0.01"))
  }

  test("extra measures: statistics and shares in the error's unit, counts and sizes as plain numbers") {
    import ErrorMetric._
    // Bloom (a rate): the filter's facts are counts, its expected rate a percentage
    assertEquals(EvalCharts.extraValue(FalsePositiveRate, "bits", 479296), "479296")
    assertEquals(EvalCharts.extraValue(FalsePositiveRate, "false_negatives", 0), "0")
    assertEquals(EvalCharts.extraValue(FalsePositiveRate, "expected_fpp", 0.0100284), "1.00%")
    // HLL: statistics and the within-2% share as percentages, even at 100%
    assertEquals(EvalCharts.extraValue(RelativeError, "p95", 0.0289), "2.89%")
    assertEquals(EvalCharts.extraValue(RelativeError, "within2pct", 1.0), "100%")
    assertEquals(EvalCharts.extraValue(RelativeError, "n", 285), "285")
    // star farms: misclassified accounts are a count, not 400%
    assertEquals(EvalCharts.extraValue(CountError, "misclassified", 4), "4")
    // top 10 (not a percentage): the lowest overlap in its unit, a share as a plain number
    assertEquals(EvalCharts.extraValue(Top10Overlap, "min", 7), "7.00")
    assertEquals(EvalCharts.extraValue(Top10Overlap, "atLeast9", 0.9166667), "0.917")
  }

  test("error values under 1% keep 3 significant digits, so 0.996% doesn't read as 1.00%") {
    assertEquals(EvalCharts.value(ErrorMetric.FalsePositiveRate, 0.009956662), "0.996%")
    assertEquals(EvalCharts.value(ErrorMetric.FalsePositiveRate, 0.000918788), "0.0919%")
    assertEquals(EvalCharts.value(ErrorMetric.RelativeError, 0.0158), "1.58%")
    assertEquals(EvalCharts.value(ErrorMetric.RelativeError, 0.0048), "0.480%")
  }

  test("write: an SVG per structure and accuracy.md") {
    val dir   = TempDir()
    val files = EvalCharts.write(dir, "2025-03-12", hll :+ doc(Structure.Bloom, Map("fpp" -> 0.01), 0.01, 100))
    assertEquals(files.map(_.getFileName.toString), Seq("hll.svg", "bloom.svg", "accuracy.md"))
    assertEquals(Files.list(dir).iterator().asScala.map(_.getFileName.toString).toSet, Set("hll.svg", "bloom.svg", "accuracy.md"))
  }
}
