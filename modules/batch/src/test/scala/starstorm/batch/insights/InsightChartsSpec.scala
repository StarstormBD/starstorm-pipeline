package starstorm.batch.insights

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.{Instant, LocalDate}
import javax.xml.parsers.DocumentBuilderFactory

import scala.collection.JavaConverters._

import starstorm.batch.eval.{TempDir, TestConfig}
import starstorm.common.config.SpikeConfig
import starstorm.common.model._

/** The insight charts and tables (STA-14) from rows whose picture is known. */
class InsightChartsSpec extends munit.FunSuite {

  private val day = LocalDate.parse("2025-03-12")
  private def t(s: String): Instant = Instant.parse(s)

  /** 24 hours of pushes peaking at 15:00, stars in three hours only; hour 23 has 9 of 12 windows. */
  private val peak: Seq[PeakHourRow] =
    (0 until 23).map(h => PeakHourRow(h, "PushEvent", if (h == 15) 2000 else 1000, 12)) ++
      Seq(PeakHourRow(23, "PushEvent", 900, 9), PeakHourRow(1, "WatchEvent", 50, 12), PeakHourRow(2, "WatchEvent", 80, 12), PeakHourRow(23, "WatchEvent", 75, 9))

  private def trend(repo: String, minutes: Long): TrendDurationRow =
    TrendDurationRow(repo, s"$repo|x", t("2025-03-12T01:00:00Z"), t("2025-03-12T01:00:00Z").plusSeconds(minutes * 60), minutes)

  private val durations  = Seq.fill(6)(trend("a/x", 5)) ++ Seq.fill(3)(trend("b/y", 10)) :+ trend("microsoft/typescript-go", 65)
  private val categories = Seq(CategoryCountRow("unexplained", 9), CategoryCountRow("dev_tool", 3), CategoryCountRow("ai_agent", 5))
  private val lead = Seq(
    TrendingLeadRow("camel-ai/camel", t("2025-03-11T04:08:40Z"), alreadyTrending = true, 12, Some("c"), Some(t("2025-03-12T01:05:00Z")), None),
    TrendingLeadRow("new/alerted", t("2025-03-12T11:53:32Z"), alreadyTrending = false, 25, Some("n"), Some(t("2025-03-12T03:53:32Z")), Some(8.0)),
    TrendingLeadRow("new/quiet", t("2025-03-13T10:43:45Z"), alreadyTrending = false, 4, None, None, None)
  )
  private val baselineRule = TestConfig.config.spike.copy(rule = SpikeRuleName.Baseline, ratio = 5, minScore = 10, fixedMinScore = 20)
  private val full = DayInsights(peak, durations, categories, Some(lead))

  /** Parses the SVG, so a broken tag or an unescaped name fails here and not in the report. */
  private def parse(svg: String): org.w3c.dom.Document =
    DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new ByteArrayInputStream(svg.getBytes(StandardCharsets.UTF_8)))

  private def texts(svg: String, tag: String): Seq[String] = {
    val nodes = parse(svg).getElementsByTagName(tag)
    (0 until nodes.getLength).map(i => nodes.item(i).getTextContent)
  }

  test("one SVG per insight and insights.md") {
    val dir   = TempDir()
    val files = InsightCharts.write(dir, day, full, baselineRule)
    assertEquals(
      files.map(_.getFileName.toString),
      Seq("peak_hours.svg", "trend_duration.svg", "top_categories.svg", "trending_lead.svg", "insights.md")
    )
    files.init.foreach(p => parse(new String(Files.readAllBytes(p), StandardCharsets.UTF_8)))
  }

  test("a live day without alerts or Trending pages: the peak hours chart, and the tables say what is missing") {
    val dir   = TempDir()
    val files = InsightCharts.write(dir, day, DayInsights(peak, Nil, Nil, None), baselineRule)
    assertEquals(files.map(_.getFileName.toString), Seq("peak_hours.svg", "insights.md"))
    val md = Files.readAllLines(files.last).asScala.mkString("\n")
    Seq("No alert closed that day.", "No alerts that day.", "No archived Trending pages for this day").foreach(s => assert(md.contains(s), s))
    assert(!md.contains("trend_duration.svg"), "no link to a chart that isn't there")
  }

  test("peak hours: the busiest hour per type, with an incomplete hour scaled to a full one") {
    val types = InsightCharts.byType(peak)
    assertEquals(types.map(_.eventType), Seq("PushEvent", "WatchEvent")) // most events first
    assertEquals(types.map(_.peakHour), Seq(15, 23))                     // 75 stars in 9 windows = 100 an hour, above 80
    assertEqualsDouble(types.head.perHour(23), 1200.0, 1e-9)
    assertEquals(types.head.total, 22 * 1000L + 2000 + 900) // totals stay as stored
    assertEquals((types(1).quietHour, types(1).quiet), (0, 0.0)) // an hour without a row had no stars

    val tips = texts(InsightCharts.peakHoursSvg(day, peak), "title")
    assertEquals(tips.size, 1 + 2 * 24)
    assert(tips.contains("PushEvent, 15:00 UTC: 2,000 an hour, 100% of its busiest hour"), tips.mkString("\n"))
    assert(texts(InsightCharts.peakHoursSvg(day, peak), "text").exists(_.contains("23:00 has 9 of 12 windows")))
  }

  test("durations: a column per 5 minutes with its count, over an hour in one column, median and longest in words") {
    val svg = InsightCharts.trendDurationSvg(day, durations)
    assertEquals(texts(svg, "title").tail, Seq("5 minutes: 6 alerts", "10 minutes: 3 alerts", "over 60 minutes: 1 alert"))
    assert(texts(svg, "text").contains("Median 5 min, 9 in 10 within 10 min, longest 65 min"))

    // 60 minutes is still its own column; with nothing longer there is no "over 60"
    val short = InsightCharts.trendDurationSvg(day, Seq(trend("a/x", 5), trend("b/y", 60)))
    assertEquals(texts(short, "title").tail, Seq("5 minutes: 1 alert", "60 minutes: 1 alert"))
    assert(!texts(short, "text").contains("over 60"))
  }

  test("categories: the most alerts first, those without an answer last") {
    val svg = InsightCharts.topCategoriesSvg(day, categories)
    assertEquals(
      texts(svg, "title").tail,
      Seq("AI agent: 5 alerts, 29% of all", "Dev tool: 3 alerts, 18% of all", "No LLM answer: 9 alerts, 53% of all")
    )
    assert(texts(svg, "text").exists(_.contains("17 alerts, 8 with a category")))
    val rare = DayInsights(peak, Nil, Seq(CategoryCountRow("security", 1), CategoryCountRow("other", 254)), None)
    assert(InsightCharts.markdown(day, rare).contains("| Security | 1 | <1% |"), "one alert of many is not 0%")
    assertEquals(InsightCharts.CategoryNames.keySet, AlertCategory.All + CategoryCountRow.Unexplained)
  }

  test("Trending: the share we alerted on, and lead times only where there is one") {
    val svg = InsightCharts.trendingLeadSvg(day, lead, baselineRule)
    val all = texts(svg, "text")
    assert(all.exists(_.contains("we alerted on 2 of 3 Trending repos (67%)")), all.mkString("\n"))
    assert(all.contains("1 alerted before Trending listed them, by up to 8.0 hours"))
    assert(all.contains("Least for an alert: 10"))

    val none = texts(InsightCharts.trendingLeadSvg(day, lead.filterNot(_.repo == "new/alerted"), baselineRule), "text")
    assert(none.contains("None of the repos new on Trending alerted, so there is no lead time to give"))

    // past the line without an alert: explained under the baseline rule, where a popular repo needs more
    val popular = lead :+ TrendingLeadRow("always/popular", t("2025-03-11T04:08:40Z"), alreadyTrending = true, 16, None, None, None)
    def note(rows: Seq[TrendingLeadRow], rule: SpikeConfig) =
      texts(InsightCharts.trendingLeadSvg(day, rows, rule), "text").exists(_.contains("They need 5 × their usual attention"))
    assert(note(popular, baselineRule))
    assert(!note(lead, baselineRule))
    assert(!note(popular, baselineRule.copy(rule = SpikeRuleName.Fixed)))

    val md = InsightCharts.markdown(day, full)
    assert(md.contains("| new/alerted | 12 Mar 11:53 | 25 | 12 Mar 03:53 | 8.0 |"), md)
    assert(md.contains("| camel-ai/camel | the day before | 12 | 12 Mar 01:05 |  |"))
  }

  test("axes that count things have whole steps and reach the largest value") {
    assertEquals(InsightCharts.countTicks(1), Seq(0.0, 1.0))
    assertEquals(InsightCharts.countTicks(9), Seq(0.0, 5.0, 10.0))
    Seq(3.0, 16.0, 58.0, 173.0, 1204.0).foreach { m =>
      val ticks = InsightCharts.countTicks(m)
      assert(ticks.last >= m && ticks.size <= 7 && ticks.forall(v => v == math.rint(v)), s"$m: $ticks")
    }
  }

  test("the least attention for an alert follows the spike rule in use") {
    val spike = TestConfig.config.spike
    assertEquals(InsightCharts.alertFloor(spike.copy(rule = SpikeRuleName.Baseline)), spike.minScore)
    assertEquals(InsightCharts.alertFloor(spike.copy(rule = SpikeRuleName.Fixed)), spike.fixedMinScore)
  }
}
