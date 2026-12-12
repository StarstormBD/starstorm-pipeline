package starstorm.batch.insights

import java.nio.file.{Files, Path, Paths}
import java.time.format.DateTimeFormatter
import java.time.{Instant, LocalDate, ZoneOffset}
import java.util.Locale

import starstorm.batch.eval.{Errors, EvalCharts, EvalRunner}
import starstorm.batch.eval.EvalCharts.{esc, f, textWidth}
import starstorm.common.config.{SpikeConfig, StarStormConfig}
import starstorm.common.model._

/** F7 charts for the report (STA-14): reads the day's `insights` and writes one SVG per insight and `insights.md`,
  * the numbers behind them as tables.
  *
  * {{{
  *   sbt "batch/runMain starstorm.batch.insights.InsightCharts"                                  replay.date, into data/insights/
  *   sbt "batch/runMain starstorm.batch.insights.InsightCharts --date=2025-03-12 --out=charts"
  * }}}
  *
  * Plain JVM (no Spark), like [[EvalCharts]], whose look it shares.
  */
object InsightCharts {

  val DefaultOut = "data/insights"

  def main(args: Array[String]): Unit = {
    val config = StarStormConfig.load()
    var day    = LocalDate.parse(config.replay.date)
    var out    = Paths.get(DefaultOut)
    args.foreach {
      case a if a.startsWith("--date=") => day = LocalDate.parse(a.stripPrefix("--date="))
      case a if a.startsWith("--out=")  => out = Paths.get(a.stripPrefix("--out="))
      case a                            => throw new IllegalArgumentException(s"Unknown argument $a; expected --date=YYYY-MM-DD or --out=DIR")
    }
    val store    = InsightsStore.open(config.mongo)
    val insights = try store.forDay(DayRange.of(day)) finally store.close()
    val found    = insights.getOrElse(throw new IllegalStateException(s"No insights of $day in ${config.mongo.database}. Run InsightsJob first."))

    val files = write(out, day, found, config.spike)
    // printed, not logged: with no Spark session log4j2 keeps its ERROR-only default and INFO lines vanish
    println(s"Wrote ${files.size} files to ${out.toAbsolutePath}: ${files.map(_.getFileName).mkString(", ")}")
  }

  /** The least attention in a window that can open an alert, whatever the repo's baseline. */
  def alertFloor(spike: SpikeConfig): Long = if (spike.rule == SpikeRuleName.Fixed) spike.fixedMinScore else spike.minScore

  /** Writes the charts and `insights.md` into `dir`. An insight with no rows has no chart. Returns the files written. */
  def write(dir: Path, day: LocalDate, i: DayInsights, spike: SpikeConfig): Seq[Path] = {
    Files.createDirectories(dir)
    val charts = Seq(
      InsightQuery.PeakHours     -> Some(i.peakHours).filter(_.nonEmpty).map(peakHoursSvg(day, _)),
      InsightQuery.TrendDuration -> Some(i.trendDurations).filter(_.nonEmpty).map(trendDurationSvg(day, _)),
      InsightQuery.TopCategories -> Some(i.topCategories).filter(_.nonEmpty).map(topCategoriesSvg(day, _)),
      InsightQuery.TrendingLead  -> i.trendingLead.filter(_.nonEmpty).map(trendingLeadSvg(day, _, spike))
    ).collect { case (query, Some(svg)) => EvalCharts.save(dir.resolve(s"$query.svg"), svg) }
    charts :+ EvalCharts.save(dir.resolve("insights.md"), markdown(day, i))
  }

  // ---------------------------------------------------------------------------------------------
  // Words and numbers

  val CategoryNames: Map[String, String] = Map(
    AlertCategory.AiAgent          -> "AI agent",
    AlertCategory.McpServerOrSkill -> "MCP server or Claude skill",
    AlertCategory.DevTool          -> "Dev tool",
    AlertCategory.Security         -> "Security",
    AlertCategory.LearningResource -> "Learning resource",
    AlertCategory.Other            -> "Other",
    CategoryCountRow.Unexplained   -> "No LLM answer"
  )

  private def count(n: Long): String = "%,d".formatLocal(Locale.ROOT, n)

  /** 4,210,000 → "4.2M", 18,400 → "18K", 912 → "912". */
  private def compact(n: Double): String =
    if (n >= 1e6) "%.1fM".formatLocal(Locale.ROOT, n / 1e6)
    else if (n >= 1e4) "%.0fK".formatLocal(Locale.ROOT, n / 1e3)
    else count(math.round(n))

  /** A whole percentage; "<1%" for a few of many, so something never reads as nothing. */
  private def pct(part: Long, whole: Long): String =
    if (whole == 0 || part == 0) "0%"
    else if (part * 200 < whole) "<1%"
    else "%.0f%%".formatLocal(Locale.ROOT, part * 100.0 / whole)

  private val Clock = DateTimeFormatter.ofPattern("d MMM HH:mm", Locale.ENGLISH).withZone(ZoneOffset.UTC)
  private def clock(t: Instant): String = Clock.format(t)

  private def hourLabel(h: Int): String = "%02d:00".formatLocal(Locale.ROOT, h)

  private def plural(n: Long, one: String): String = s"${count(n)} $one${if (n == 1) "" else "s"}"

  /** One event type over the day. `perHour` is events per hour as if every hour were complete: events of the hour /
    * its windows × 12, so an hour with open windows compares fairly.
    */
  final case class TypeDay(eventType: String, total: Long, perHour: Map[Int, Double]) {
    val (peakHour, peak)   = perHour.maxBy { case (h, n) => (n, -h) }
    val (quietHour, quiet) = perHour.minBy { case (h, n) => (n, h) }
    def share(hour: Int): Double = perHour.getOrElse(hour, 0.0) / peak
  }

  private val WindowsPerHour = 12

  /** Event types with the most events first. Every stored hour is included: a type absent from one had 0 events. */
  def byType(rows: Seq[PeakHourRow]): Seq[TypeDay] = {
    val hours = rows.map(_.hour).distinct
    rows
      .groupBy(_.eventType)
      .map { case (t, rs) =>
        val found = rs.map(r => r.hour -> r.events.toDouble / r.windows * WindowsPerHour).toMap
        TypeDay(t, rs.map(_.events).sum, hours.map(h => h -> found.getOrElse(h, 0.0)).toMap)
      }
      .toSeq
      .sortBy(t => (-t.total, t.eventType))
  }

  /** Hours stored with fewer than 12 windows, e.g. Seq(23 -> 9) after a replay. */
  private def partialHours(rows: Seq[PeakHourRow]): Seq[(Int, Int)] =
    rows.map(r => r.hour -> r.windows).distinct.filter(_._2 < WindowsPerHour).sortBy(_._1)

  /** Categories with the most alerts first, then the alerts without an answer. */
  private def orderedCategories(rows: Seq[CategoryCountRow]): Seq[CategoryCountRow] =
    rows.sortBy(r => (r.category == CategoryCountRow.Unexplained, -r.alerts, r.category))

  private def percentile(minutes: Seq[Long], p: Double): Long =
    Errors.percentile(minutes.map(_.toDouble).sorted.toIndexedSeq, p).toLong

  // ---------------------------------------------------------------------------------------------
  // Charts

  private val Width = 720
  private val Left  = 24.0

  /** The classes these charts add to [[EvalCharts.Style]]: bars, dots off the emphasis, the reference line, and the
    * heatmap's one-hue ramp (light to dark; dark to light on a dark surface, so "low" always recedes).
    */
  private val Style: String = {
    val ramp = Seq("#cce3fd", "#b6d5f8", "#9dc8f7", "#84b9f3", "#6aabf1", "#519ced", "#338ced", "#257de0", "#2370cd", "#1b64be", "#1757ac", "#0f4a96", "#0e3d7e")
    def classes(colors: Seq[String]) = colors.zipWithIndex.map { case (c, i) => s".h$i{fill:$c}" }.mkString
    s"""<style>
       |.bar{fill:#257de0}.rest{fill:#b3b3b3}.ring{stroke:#ffffff;stroke-width:2}.ref{stroke:#666666;stroke-width:1.5;stroke-dasharray:6 4}
       |.empty{fill:#f4f4f4}.mark{fill:#ffffff}.num{font-variant-numeric:tabular-nums}.group{font-weight:600}
       |${classes(ramp)}
       |@media (prefers-color-scheme:dark){
       |.bar{fill:#338ced}.rest{fill:#6b6b6b}.ring{stroke:#191919}.ref{stroke:#9c9c9c}.empty{fill:#242424}.mark{fill:#191919}
       |${classes(ramp.reverse)}}
       |</style>
       |""".stripMargin
  }
  private val RampSteps = 13

  /** The frame every chart shares: title, description for screen readers, background, heading and subtitle lines. */
  private def frame(height: Double, title: String, desc: String, subtitles: Seq[String])(body: String): String = {
    val h = math.ceil(height).toInt
    s"""<svg xmlns="http://www.w3.org/2000/svg" width="$Width" height="$h" viewBox="0 0 $Width $h" role="img" aria-labelledby="t d">
       |<title id="t">${esc(title)}</title>
       |<desc id="d">${esc(desc)}</desc>
       |${EvalCharts.Style}$Style<rect class="bg" width="$Width" height="$h"/>
       |<text class="ink title" x="${f(Left)}" y="32">${esc(title)}</text>
       |${subtitles.zipWithIndex.map { case (s, i) => s"""<text class="muted" x="${f(Left)}" y="${54 + 18 * i}">${esc(s)}</text>""" }.mkString("\n")}
       |$body</svg>
       |""".stripMargin
  }

  private def text(x: Double, y: Double, s: String, cls: String, anchor: String = "start"): String =
    s"""<text class="$cls" x="${f(x)}" y="${f(y)}" text-anchor="$anchor">${esc(s)}</text>\n"""

  private def vline(x: Double, y1: Double, y2: Double, cls: String): String =
    s"""<line class="$cls" x1="${f(x)}" x2="${f(x)}" y1="${f(y1)}" y2="${f(y2)}"/>\n"""

  private def hline(x1: Double, x2: Double, y: Double, cls: String): String =
    s"""<line class="$cls" x1="${f(x1)}" x2="${f(x2)}" y1="${f(y)}" y2="${f(y)}"/>\n"""

  /** Ticks from 0 to a round number at or above `max`, in whole steps (these axes count things). */
  def countTicks(max: Double, about: Int = 4): Seq[Double] = {
    val nice = EvalCharts.niceStep(math.max(max, 1) / about)
    val step = if (nice < 1) 1.0 else if (nice == 2.5) 5.0 else nice
    (0 to math.ceil(math.max(max, 1) / step - 1e-9).toInt).map(_ * step)
  }

  /** Insight 1: one row per event type, one cell per hour, shaded by the share of that type's own busiest hour. The
    * types differ 1,000-fold in size, so a shared scale would only show pushes.
    */
  def peakHoursSvg(day: LocalDate, rows: Seq[PeakHourRow]): String = {
    val types   = byType(rows)
    val stored  = rows.map(_.hour).toSet
    val partial = partialHours(rows)
    val top     = 118.0
    val rowH    = 22.0
    val x0      = Left + 196
    val cellW   = 15.5
    val x1      = x0 + 24 * cellW
    val bottom  = top + types.size * rowH

    val sb = new StringBuilder
    sb ++= text(x1 + 48, top - 10, "Busiest", "muted small", "end")
    sb ++= text(Width - Left, top - 10, "Events", "muted small", "end")
    types.zipWithIndex.foreach { case (t, i) =>
      val y = top + i * rowH
      sb ++= text(x0 - 10, y + 15, t.eventType.stripSuffix("Event"), "ink", "end")
      (0 until 24).foreach { h =>
        val cls = if (!stored(h)) "empty" else if (t.perHour(h) == 0) "empty" else s"h${math.min(RampSteps - 1, (t.share(h) * RampSteps).toInt)}"
        val tip =
          if (!stored(h)) s"${hourLabel(h)} UTC: no data"
          else s"${t.eventType}, ${hourLabel(h)} UTC: ${count(math.round(t.perHour(h)))} an hour, ${pct(math.round(t.perHour(h)), math.round(t.peak))} of its busiest hour"
        // 2 px of surface between cells
        sb ++= s"""<g><title>${esc(tip)}</title><rect class="$cls" x="${f(x0 + h * cellW + 1)}" y="${f(y + 1)}" width="${f(cellW - 2)}" height="${f(rowH - 2)}" rx="2"/>""" +
          (if (stored(h) && h == t.peakHour) s"""<circle class="mark" cx="${f(x0 + (h + 0.5) * cellW)}" cy="${f(y + rowH / 2)}" r="3"/>""" else "") + "</g>\n"
      }
      sb ++= text(x1 + 48, y + 15, hourLabel(t.peakHour), "ink num", "end")
      sb ++= text(Width - Left, y + 15, compact(t.total), "muted num", "end")
    }
    (0 to 21 by 3).foreach(h => sb ++= text(x0 + (h + 0.5) * cellW, bottom + 18, "%02d".formatLocal(Locale.ROOT, h), "muted num", "middle"))
    sb ++= text(x0 + 23.5 * cellW, bottom + 18, "23", "muted num", "middle")
    sb ++= text((x0 + x1) / 2, bottom + 38, "Hour of the day (UTC)", "muted", "middle")

    // the scale
    val ly = bottom + 62
    sb ++= text(x0 - 10, ly + 10, "Share of the type's busiest hour", "muted small", "end")
    (0 until RampSteps).foreach(i => sb ++= s"""<rect class="h$i" x="${f(x0 + i * 14)}" y="${f(ly)}" width="14" height="12"/>\n""")
    sb ++= text(x0 + RampSteps * 14 + 8, ly + 10, "0% to 100%; the dot marks the busiest hour", "muted small")

    val busiest = types.groupBy(_.peakHour).toSeq.sortBy { case (h, ts) => (-ts.size, h) }.headOption
    val note = partial.map { case (h, w) => s"${hourLabel(h)} has $w of 12 windows, scaled to a full hour" }.mkString("; ")
    frame(
      ly + 34,
      "Peak hours by event type",
      s"Events per hour of $day for ${types.size} event types, each shaded relative to its own busiest hour." +
        busiest.map { case (h, ts) => s" ${ts.size} types peak at ${hourLabel(h)} UTC." }.getOrElse(""),
      Seq(s"$day · ${count(types.map(_.total).sum)} events without bots, each row against its own busiest hour") ++ Some(note).filter(_.nonEmpty)
    )(sb.toString)
  }

  /** Insight 2: how many trends lasted how long, one column per 5 minutes up to an hour, longer ones in a last
    * column. Every column carries its count, so there is no value axis.
    */
  def trendDurationSvg(day: LocalDate, rows: Seq[TrendDurationRow]): String = {
    val minutes = rows.map(_.durationMinutes)
    val step    = 5
    val hour    = 60 / step // column k: up to k × 5 minutes; column 13: over an hour
    def bin(m: Long): Int = math.max(1, math.min(hour + 1, math.ceil(m.toDouble / step).toInt))
    val counts  = minutes.groupBy(bin).map { case (b, ms) => b -> ms.size }
    val bins    = counts.keys.max
    val median  = percentile(minutes, 0.5)

    val (x0, x1, top, bottom) = (Left, Width - Left, 108.0, 330.0)
    val slot                  = (x1 - x0) / bins
    val barW                  = math.min(24.0, slot - 2)
    def x(b: Int): Double     = x0 + (b - 0.5) * slot
    def y(n: Double): Double  = bottom - n / counts.values.max * (bottom - top)
    def label(b: Int): String = if (b > hour) "over 60" else (b * step).toString

    val sb = new StringBuilder
    (1 to bins).foreach { b =>
      val n = counts.getOrElse(b, 0)
      if (n > 0) {
        sb ++= s"""<g><title>${esc(s"${label(b)} minutes: ${plural(n, "alert")}")}</title>${column(x(b) - barW / 2, y(n), barW, bottom)}</g>\n"""
        sb ++= text(x(b), y(n) - 6, count(n), "ink num", "middle")
      }
      sb ++= text(x(b), bottom + 18, label(b), "muted num", "middle")
    }
    sb ++= hline(x0, x1, bottom, "axis")
    sb ++= text((x0 + x1) / 2, bottom + 40, "Minutes from the alert's start until it closed", "muted", "middle")

    frame(
      bottom + 58,
      "How long trends last",
      s"Histogram of the duration of ${rows.size} closed alerts on $day. Median $median minutes, longest ${minutes.max}.",
      Seq(
        s"$day · ${plural(rows.size, "closed alert")} on ${plural(rows.map(_.repo).distinct.size, "repo")}",
        s"Median $median min, 9 in 10 within ${percentile(minutes, 0.9)} min, longest ${minutes.max} min"
      )
    )(sb.toString)
  }

  /** A column from the baseline up, its top corners rounded by 4 px. */
  private def column(x: Double, yTop: Double, w: Double, yBase: Double): String = {
    val r = math.min(4.0, math.min(w / 2, yBase - yTop))
    s"""<path class="bar" d="M${f(x)},${f(yBase)} V${f(yTop + r)} Q${f(x)},${f(yTop)} ${f(x + r)},${f(yTop)} H${f(x + w - r)} Q${f(x + w)},${f(yTop)} ${f(x + w)},${f(yTop + r)} V${f(yBase)} Z"/>"""
  }

  /** Insight 3: alerts per category, the most first. Alerts without an answer come last, in grey: they are no category. */
  def topCategoriesSvg(day: LocalDate, rows: Seq[CategoryCountRow]): String = {
    val ordered   = orderedCategories(rows)
    val total     = ordered.map(_.alerts).sum
    val explained = ordered.filter(_.category != CategoryCountRow.Unexplained).map(_.alerts).sum
    val (top, rowH, barH) = (84.0, 34.0, 18.0)
    val x0        = Left + 196
    val scale     = (Width - Left - 60 - x0) / ordered.map(_.alerts).max

    val sb = new StringBuilder
    ordered.zipWithIndex.foreach { case (r, i) =>
      val y    = top + i * rowH
      val w    = math.max(2.0, r.alerts * scale)
      val rad  = math.min(4.0, w)
      val name = CategoryNames.getOrElse(r.category, r.category)
      val cls  = if (r.category == CategoryCountRow.Unexplained) "rest" else "bar"
      sb ++= text(x0 - 10, y + 13, name, "ink", "end")
      sb ++= s"""<g><title>${esc(s"$name: ${plural(r.alerts, "alert")}, ${pct(r.alerts, total)} of all")}</title>"""
      sb ++= s"""<path class="$cls" d="M${f(x0)},${f(y)} H${f(x0 + w - rad)} Q${f(x0 + w)},${f(y)} ${f(x0 + w)},${f(y + rad)} V${f(y + barH - rad)} Q${f(x0 + w)},${f(y + barH)} ${f(x0 + w - rad)},${f(y + barH)} H${f(x0)} Z"/></g>\n"""
      sb ++= text(x0 + w + 8, y + 13, count(r.alerts), "ink num")
    }
    val bottom = top + ordered.size * rowH - (rowH - barH) + 6
    sb ++= vline(x0, top - 6, bottom, "axis")
    frame(
      bottom + 24,
      "Which kinds of repos trend most",
      s"Alerts per LLM category on $day: " + ordered.map(r => s"${CategoryNames.getOrElse(r.category, r.category)} ${r.alerts}").mkString(", ") + ".",
      Seq(s"$day · ${plural(total, "alert")}, ${count(explained)} with a category from the LLM")
    )(sb.toString)
  }

  /** Insight 4: each repo on the Trending page by its highest 5-minute attention of the day, against the least that
    * can open an alert. Alerted repos are the emphasis; when they were listed is in the tooltip and the table.
    */
  def trendingLeadSvg(day: LocalDate, rows: Seq[TrendingLeadRow], spike: SpikeConfig): String = {
    val floor = alertFloor(spike)
    val groups = Seq(
      s"New on Trending on $day or the day after" -> rows.filterNot(_.alreadyTrending),
      "Already on Trending the day before"        -> rows.filter(_.alreadyTrending)
    ).filter(_._2.nonEmpty).map { case (name, rs) => (name, rs.sortBy(r => (-r.peakAttention, r.repo.toLowerCase(Locale.ROOT)))) }
    val alerted = rows.count(_.alertId.isDefined)
    val leads   = rows.flatMap(_.hoursEarlier)

    val (x0, x1) = (Left + 296, Width - Left - 12)
    val ticks    = countTicks(math.max(rows.map(_.peakAttention).max, floor).toDouble)
    def x(v: Double): Double = x0 + v / ticks.last * (x1 - x0)
    val (top, rowH, headH) = (148.0, 18.0, 30.0)
    val bottom = top + groups.map { case (_, rs) => headH + rs.size * rowH }.sum + 6

    val sb = new StringBuilder
    // legend: two kinds of dot
    sb ++= s"""<circle class="bar" cx="${f(Left + 6)}" cy="104" r="5"/>\n""" + text(Left + 18, 108, "We alerted", "ink small")
    val lx = Left + 18 + textWidth("We alerted") + 22
    sb ++= s"""<circle class="rest" cx="${f(lx)}" cy="104" r="5"/>\n""" + text(lx + 12, 108, "No alert", "ink small")

    ticks.foreach { t =>
      sb ++= vline(x(t), top, bottom, if (t == 0) "axis" else "grid")
      sb ++= text(x(t), bottom + 18, count(t.toLong), "muted num", "middle")
    }
    sb ++= vline(x(floor.toDouble), top - 4, bottom, "ref")
    sb ++= text(x(floor.toDouble), top - 10, s"Least for an alert: $floor", "muted small", "middle")
    sb ++= text((x0 + x1) / 2, bottom + 40, "Highest attention in 5 minutes that day (stars + 2 × forks)", "muted", "middle")
    // Under the baseline rule a repo can pass the line and still not alert; say why, or it looks like a miss.
    val popular = spike.rule != SpikeRuleName.Fixed && rows.exists(r => r.alertId.isEmpty && r.peakAttention >= floor)
    if (popular)
      sb ++= text(Left, bottom + 64, s"Past the line without an alert: repos that are always popular. They need ${EvalRunner.number(spike.ratio)} × their usual attention.", "muted small")

    var y = top
    groups.foreach { case (name, rs) =>
      sb ++= text(Left, y + 20, s"$name (${rs.size})", "ink small group")
      y += headH
      rs.foreach { r =>
        val cy  = y + rowH / 2
        val tip = s"${r.repo}: at most ${r.peakAttention} in 5 minutes; ${if (r.alreadyTrending) "already trending" else s"first seen on Trending ${clock(r.firstTrendingAt)} UTC"}; " +
          r.alertStart.map(s => s"alert at ${clock(s)} UTC").getOrElse("no alert")
        sb ++= text(x0 - 12, cy + 4, r.repo, if (r.alertId.isDefined) "ink small" else "muted small", "end")
        sb ++= s"""<g><title>${esc(tip)}</title><rect x="${f(Left)}" y="${f(y)}" width="${f(x1 - Left)}" height="${f(rowH)}" fill="transparent"/>"""
        sb ++= s"""<circle class="${if (r.alertId.isDefined) "bar" else "rest"} ring" cx="${f(x(r.peakAttention.toDouble))}" cy="${f(cy)}" r="5"/></g>\n"""
        y += rowH
      }
    }

    frame(
      bottom + (if (popular) 80 else 58),
      "GitHub Trending against our alerts",
      s"${rows.size} repos on GitHub's Trending page on $day and the day after by their highest 5-minute attention; $alerted of them alerted.",
      Seq(
        s"$day and the day after · we alerted on $alerted of ${rows.size} Trending repos (${pct(alerted, rows.size)})",
        if (leads.isEmpty) "None of the repos new on Trending alerted, so there is no lead time to give"
        else if (leads.max <= 0) "Every alert came after the repo was on Trending"
        else s"${leads.count(_ > 0)} alerted before Trending listed them, by up to ${"%.1f".formatLocal(Locale.ROOT, leads.max)} hours"
      )
    )(sb.toString)
  }

  // ---------------------------------------------------------------------------------------------
  // Tables

  /** Every number behind the charts, for the report. */
  def markdown(day: LocalDate, i: DayInsights): String = {
    val sb = new StringBuilder
    sb ++= s"# Insights of $day\n\nFrom the `insights` collection (Spark SQL, `InsightsJob`). Times are UTC; bots are left out.\n\n"

    sb ++= "## Peak hours by event type\n\n![Peak hours by event type](peak_hours.svg)\n\n"
    partialHours(i.peakHours).foreach { case (h, w) =>
      sb ++= s"${hourLabel(h)} has $w of its 12 windows (the last windows of a run stay open), so its hourly numbers are scaled to a full hour; the totals are what was stored.\n\n"
    }
    sb ++= "| Event type | Events | Busiest hour | Events in it | Quietest hour | Events in it |\n|---|---:|---|---:|---|---:|\n"
    byType(i.peakHours).foreach { t =>
      sb ++= s"| ${t.eventType} | ${count(t.total)} | ${hourLabel(t.peakHour)} | ${count(math.round(t.peak))} | ${hourLabel(t.quietHour)} | ${count(math.round(t.quiet))} |\n"
    }

    sb ++= "\n## How long trends last\n\n"
    val minutes = i.trendDurations.map(_.durationMinutes)
    if (minutes.isEmpty) sb ++= "No alert closed that day.\n"
    else {
      sb ++= "![How long trends last](trend_duration.svg)\n\n"
      sb ++= s"A trend lasts from its alert's start until the alert closes. ${plural(minutes.size, "closed alert")} on ${plural(i.trendDurations.map(_.repo).distinct.size, "repo")}: " +
        s"median ${percentile(minutes, 0.5)} min, 90th percentile ${percentile(minutes, 0.9)} min, longest ${minutes.max} min; " +
        s"${count(minutes.count(_ <= 5))} (${pct(minutes.count(_ <= 5), minutes.size)}) lasted a single 5-minute window.\n\nLongest:\n\n"
      sb ++= "| Repo | Start | End | Minutes |\n|---|---|---|---:|\n"
      i.trendDurations.sortBy(r => (-r.durationMinutes, r.start.toEpochMilli)).take(10).foreach { r =>
        sb ++= s"| ${r.repo} | ${clock(r.start)} | ${clock(r.end)} | ${r.durationMinutes} |\n"
      }
    }

    sb ++= "\n## Which kinds of repos trend most\n\n"
    if (i.topCategories.isEmpty) sb ++= "No alerts that day.\n"
    else {
      val total = i.topCategories.map(_.alerts).sum
      sb ++= "![Which kinds of repos trend most](top_categories.svg)\n\n| Category (LLM) | Alerts | Share |\n|---|---:|---:|\n"
      orderedCategories(i.topCategories).foreach(r => sb ++= s"| ${CategoryNames.getOrElse(r.category, r.category)} | ${count(r.alerts)} | ${pct(r.alerts, total)} |\n")
    }

    sb ++= "\n## GitHub Trending against our alerts\n\n"
    i.trendingLead match {
      case None => sb ++= "No archived Trending pages for this day, so there is nothing to compare with.\n"
      case Some(rows) =>
        val alerted = rows.count(_.alertId.isDefined)
        val fresh   = rows.filterNot(_.alreadyTrending)
        val leads   = rows.flatMap(_.hoursEarlier).sorted
        sb ++= "![GitHub Trending against our alerts](trending_lead.svg)\n\n"
        sb ++= s"GitHub's Trending page (all languages) on $day and the day after, from archived snapshots (Wayback Machine), a few a day. " +
          s"We alerted on $alerted of ${plural(rows.size, "repo")} (${pct(alerted, rows.size)}). " +
          s"${fresh.size} of them were new on the page in those two days; we alerted on ${fresh.count(_.alertId.isDefined)}. "
        sb ++= (if (alerted == 0) "So there is no lead time to give.\n\n"
                else if (leads.isEmpty) "The repos we alerted on were already trending the day before, when our data had not started, so no lead time can be given.\n\n"
                else s"Hours earlier than Trending (at most, since a repo was listed some time before the snapshot): ${leads.map("%.1f".formatLocal(Locale.ROOT, _)).mkString(", ")}.\n\n")
        sb ++= "| Repo | First seen on Trending | Highest attention in 5 min | Our alert | Hours earlier |\n|---|---|---:|---|---:|\n"
        rows.foreach { r =>
          val first = if (r.alreadyTrending) "the day before" else clock(r.firstTrendingAt)
          val alert = r.alertStart.map(clock).getOrElse("none")
          sb ++= s"| ${r.repo} | $first | ${r.peakAttention} | $alert | ${r.hoursEarlier.map("%.1f".formatLocal(Locale.ROOT, _)).getOrElse("")} |\n"
        }
    }
    sb.toString
  }
}
