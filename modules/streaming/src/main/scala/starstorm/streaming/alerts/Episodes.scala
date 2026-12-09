package starstorm.streaming.alerts

import java.time.{Duration, Instant}

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.Dataset
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}

import starstorm.common.config.StarFarmConfig
import starstorm.common.model.{AlertChange, AlertChangeKind, AlertDoc, AlertStatus, EventType, GhEvent, RepoWindow}
import starstorm.common.mongo.Ids

/** The open alert of one repo: what Q2 keeps per repo while the repo has an active alert.
  *
  * @param start           start of the first spiking window (the alert's `_id` is repo + start)
  * @param lastSpikeEnd    end of the latest spiking window
  * @param lastWindowStart start of the latest window processed, to skip a window Q1 sends again
  * @param stars           distinct stargazers in the episode's windows so far (F11)
  * @param farmStars       how many of them were star farms when they starred
  */
final case class OpenAlert(
    start: Instant,
    lastSpikeEnd: Instant,
    lastWindowStart: Instant,
    latestScore: Long,
    peakScore: Long,
    baseline: Option[Double],
    rule: String,
    stars: Long = 0,
    farmStars: Long = 0
) {

  /** Share of the episode's stars from star-farm accounts, 0 to 1 (0 with no stars yet). */
  def starFarmShare: Double = if (stars == 0) 0.0 else farmStars.toDouble / stars
}

/** One output row of Q2: an alert change as sent to `trend-alerts`, with the star-farm share that only
  * the `alerts` document carries.
  */
final case class AlertUpdate(change: AlertChange, starFarmShare: Double)

/** Q2's input, one stream: Q1's final windows and every star from `github-events`. Exactly one of
  * `window` and `star` is set. `eventTime` is the window's end for both, the column of the watermark.
  */
final case class Q2Input(window: Option[RepoWindow], star: Option[Star], eventTime: Instant)

/** Everything Q2 keeps: the open alerts and the star-farm windows. */
final case class Q2State(alerts: Map[String, OpenAlert], starWindows: Seq[StarWindow])

/** Q2's alert episodes (F4, FR-005, US2) and suspicious badge (F11, FR-013, US4): one alert per spike
  * episode of a repo, opened on the first spiking window, updated in place while the repo keeps spiking,
  * closed after `closeAfterQuietWindows` windows in a row without a spike. A later spike opens a new alert.
  * An alert is suspicious when more than `starFarm.suspiciousShare` of its episode's stars so far came from
  * star-farm accounts ([[StarFarm]]), re-checked with each window while it is active.
  *
  * Input is Q1's `repo-windows` (each (repo, window) once, final, only with attention > 0, so a quiet window
  * usually has no row at all) and the stars of `github-events`. A repo that goes quiet is closed when the
  * watermark passes the end of its last quiet window.
  *
  * @param rule                   when a window is a spike ([[SpikeRule]], from config)
  * @param windowMinutes          window length, `starstorm.streaming.windowMinutes`
  * @param closeAfterQuietWindows `starstorm.spike.closeAfterQuietWindows` (3 = 15 minutes of event time)
  * @param starFarm               `starstorm.starFarm`: stars per hour of a star farm, and the suspicious share
  */
final case class Episodes(
    rule: SpikeRule,
    windowMinutes: Int,
    closeAfterQuietWindows: Int,
    starFarm: StarFarmConfig = Episodes.DefaultStarFarm
) {
  require(closeAfterQuietWindows > 0, s"closeAfterQuietWindows must be positive, was $closeAfterQuietWindows")

  private val windowMs    = windowMinutes * 60000L
  private val quietMillis = closeAfterQuietWindows * windowMs

  /** End of the last quiet window that closes the alert, if no spike comes before it. */
  def closeAt(alert: OpenAlert): Instant = alert.lastSpikeEnd.plusMillis(quietMillis)

  /** The streaming query: every alert change, in order per repo. Rows (windows and stars) more than
    * `watermarkMinutes` of event time behind the latest window end seen are dropped as late (a window Q1
    * sends again after a crash).
    *
    * One state for the whole of Q2, not one per repo: the star-farm check needs every account's stars
    * across all repos, and Spark can't put a second stateful step in front of this one. The work per
    * micro-batch is small (a day is about 270k windows and a few hundred thousand stars), so one task
    * keeps up.
    *
    * The watermark comes from the windows only. Stars are read straight from `github-events`, ahead of Q1:
    * if they moved the watermark, a Q1 that falls behind would see its windows dropped as late.
    */
  def changes(windows: Dataset[RepoWindow], events: Dataset[GhEvent], watermarkMinutes: Int): Dataset[AlertUpdate] = {
    import windows.sparkSession.implicits._
    val windowMs = this.windowMs // a local, so the lambda below doesn't capture `this`
    val windowRows = windows
      .map(w => Q2Input(Some(w), None, w.windowEnd))
      .withWatermark("eventTime", s"$watermarkMinutes minutes")
    val starRows = events
      .filter(e => e.eventType == EventType.Watch && !GhEvent.isBot(e.actor))
      .map { e =>
        val start = Math.floorDiv(e.createdAt.toEpochMilli, windowMs) * windowMs
        Q2Input(None, Some(Star(e.repo, e.actor, start)), Instant.ofEpochMilli(start + windowMs))
      }
    windowRows
      .union(starRows) // windows first: the union's columns, with the watermark, are theirs
      .groupByKey(_ => Episodes.StateKey)
      .flatMapGroupsWithState(OutputMode.Update(), GroupStateTimeout.EventTimeTimeout())(update _)
  }

  /** One micro-batch of Q2: its new stars and windows, or a timeout when no row came. */
  def update(key: String, rows: Iterator[Q2Input], state: GroupState[Q2State]): Iterator[AlertUpdate] = {
    val watermarkMs = state.getCurrentWatermarkMs()
    val previous    = state.getOption.getOrElse(Q2State(Map.empty, Seq.empty))
    val stars       = new StarWindows(previous.starWindows, windowMs, starFarm.minStarsPerHour.toLong)
    val alerts      = mutable.Map(previous.alerts.toSeq: _*)
    val out         = ArrayBuffer.empty[AlertUpdate]

    val (windowRows, starRows) = rows.toSeq.partition(_.window.isDefined)
    starRows.foreach(r => stars.add(r.star.get)) // stars first: a window's farm check needs all its stars
    windowRows.flatMap(_.window).groupBy(_.repo).toSeq.sortBy(_._1).foreach { case (repo, repoRows) =>
      val (open, changes) = onWindows(repo, alerts.get(repo), repoRows, w => stars.count(w.repo, w.windowStart.toEpochMilli))
      out ++= changes
      open match {
        case Some(alert) => alerts(repo) = alert
        case None        => alerts -= repo
      }
    }
    // Alerts whose last quiet window ended before the watermark: no row can still come to keep them open.
    alerts.toSeq.sortBy(_._1).foreach { case (repo, alert) =>
      if (closeAt(alert).toEpochMilli < watermarkMs) {
        out += close(repo, alert)
        alerts -= repo
      }
    }

    stars.prune(watermarkMs)
    if (alerts.isEmpty && stars.isEmpty) state.remove()
    else {
      state.update(Q2State(alerts.toMap, stars.toState))
      if (alerts.nonEmpty) state.setTimeoutTimestamp(alerts.values.map(closeAt(_).toEpochMilli).min)
    }
    out.iterator
  }

  /** Applies a repo's new windows (in any order) to its open alert. Returns the open alert afterwards and
    * the changes, in event-time order. A window at or before the last one processed is skipped.
    *
    * @param starsOf a window's stars and star farms (F11); they count while the alert is open
    */
  def onWindows(
      repo: String,
      open: Option[OpenAlert],
      rows: Seq[RepoWindow],
      starsOf: RepoWindow => StarCount = _ => StarCount.None
  ): (Option[OpenAlert], Seq[AlertUpdate]) = {
    val changes = ArrayBuffer.empty[AlertUpdate]
    var current = open

    rows.sortBy(_.windowStart.toEpochMilli).foreach { w =>
      val repeated = current.exists(a => !w.windowStart.isAfter(a.lastWindowStart))
      if (!repeated) {
        // Quiet windows (no row) before this one may already have closed the alert.
        current.filter(a => !w.windowStart.isBefore(closeAt(a))).foreach { a =>
          changes += close(repo, a)
          current = None
        }
        val spike = rule.isSpike(repo, w.attention)
        lazy val s = starsOf(w)
        def withStars(a: OpenAlert): OpenAlert = a.copy(stars = a.stars + s.stars, farmStars = a.farmStars + s.farmStars)
        current = current match {
          case Some(a) if spike =>
            val updated = withStars(a).copy(
              lastSpikeEnd = w.windowEnd,
              lastWindowStart = w.windowStart,
              latestScore = w.attention,
              peakScore = math.max(a.peakScore, w.attention)
            )
            changes += change(repo, AlertChangeKind.Updated, updated, w.windowEnd)
            Some(updated)
          case Some(a) if !w.windowEnd.isBefore(closeAt(a)) => // this quiet window is the last one needed
            changes += close(repo, withStars(a))
            None
          case Some(a) =>
            Some(withStars(a).copy(lastWindowStart = w.windowStart))
          case None if spike =>
            val opened = OpenAlert(
              start = w.windowStart,
              lastSpikeEnd = w.windowEnd,
              lastWindowStart = w.windowStart,
              latestScore = w.attention,
              peakScore = w.attention,
              baseline = rule.baseline(repo),
              rule = rule.name,
              stars = s.stars,
              farmStars = s.farmStars
            )
            changes += change(repo, AlertChangeKind.Opened, opened, w.windowEnd)
            Some(opened)
          case None => None
        }
      }
    }
    (current, changes.toSeq)
  }

  /** The alert closed: `end` is the end of its last spiking window; the change happens at the end of the
    * last quiet window.
    */
  def close(repo: String, alert: OpenAlert): AlertUpdate = {
    val u = change(repo, AlertChangeKind.Closed, alert, closeAt(alert))
    u.copy(change = u.change.copy(status = AlertStatus.Closed, end = Some(alert.lastSpikeEnd)))
  }

  private def change(repo: String, kind: String, alert: OpenAlert, windowEnd: Instant): AlertUpdate =
    AlertUpdate(
      AlertChange(
        alertId = Ids.alert(repo, alert.start),
        repo = repo,
        change = kind,
        status = AlertStatus.Active,
        start = alert.start,
        end = None,
        windowEnd = windowEnd,
        latestScore = alert.latestScore,
        peakScore = alert.peakScore,
        baseline = alert.baseline,
        rule = alert.rule,
        suspicious = alert.starFarmShare > starFarm.suspiciousShare
      ),
      alert.starFarmShare
    )
}

object Episodes {

  /** The one key of Q2's state (see [[Episodes.changes]]). */
  val StateKey = "q2"

  /** `starstorm.starFarm` in conf/application.conf: 50 stars in an hour, more than half of the stars. */
  val DefaultStarFarm: StarFarmConfig = StarFarmConfig(minStarsPerHour = 50, suspiciousShare = 0.5)

  /** Q2's fields of the `alerts` document after a change. `durationMinutes` runs from the start to the end of
    * the last spiking window: `end` once closed, else the window that caused the change (a spiking one).
    */
  def toDoc(u: AlertUpdate): AlertDoc = {
    val c = u.change
    AlertDoc(
      _id = c.alertId,
      repo = c.repo,
      status = c.status,
      start = c.start,
      end = c.end,
      durationMinutes = Duration.between(c.start, c.end.getOrElse(c.windowEnd)).toMinutes,
      latestScore = c.latestScore,
      peakScore = c.peakScore,
      baseline = c.baseline,
      rule = c.rule,
      suspicious = c.suspicious,
      starFarmShare = u.starFarmShare,
      updatedAt = c.windowEnd
    )
  }
}
