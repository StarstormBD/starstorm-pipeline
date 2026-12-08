package starstorm.streaming.alerts

import java.time.{Duration, Instant}

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.Dataset
import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}

import starstorm.common.model.{AlertChange, AlertChangeKind, AlertDoc, AlertStatus, RepoWindow}
import starstorm.common.mongo.Ids

/** The open alert of one repo: the state Q2 keeps per repo while the repo has an active alert. Repos with
  * no active alert keep no state.
  *
  * @param start           start of the first spiking window (the alert's `_id` is repo + start)
  * @param lastSpikeEnd    end of the latest spiking window
  * @param lastWindowStart start of the latest window processed, to skip a window Q1 sends again
  */
final case class OpenAlert(
    start: Instant,
    lastSpikeEnd: Instant,
    lastWindowStart: Instant,
    latestScore: Long,
    peakScore: Long,
    baseline: Option[Double],
    rule: String
)

/** Q2's alert episodes (F4, FR-005, US2): one alert per spike episode of a repo, opened on the first spiking
  * window, updated in place while the repo keeps spiking, closed after `closeAfterQuietWindows` windows in a
  * row without a spike. A later spike opens a new alert.
  *
  * Input is Q1's `repo-windows`: each (repo, window) once, final, and only with attention > 0, so a quiet
  * window usually has no row at all. A repo that goes quiet is closed by an event-time timeout instead: when
  * the watermark passes the end of its last quiet window.
  *
  * @param rule                   when a window is a spike ([[SpikeRule]], from config)
  * @param windowMinutes          window length, `starstorm.streaming.windowMinutes`
  * @param closeAfterQuietWindows `starstorm.spike.closeAfterQuietWindows` (3 = 15 minutes of event time)
  */
final case class Episodes(rule: SpikeRule, windowMinutes: Int, closeAfterQuietWindows: Int) {
  require(closeAfterQuietWindows > 0, s"closeAfterQuietWindows must be positive, was $closeAfterQuietWindows")

  private val quietMillis = closeAfterQuietWindows * windowMinutes * 60000L

  /** End of the last quiet window that closes the alert, if no spike comes before it. */
  def closeAt(alert: OpenAlert): Instant = alert.lastSpikeEnd.plusMillis(quietMillis)

  /** The streaming query: every alert change, in order per repo. Rows more than `watermarkMinutes` of event
    * time behind the latest window seen are dropped (a window Q1 sends again after a crash).
    */
  def changes(rows: Dataset[RepoWindow], watermarkMinutes: Int): Dataset[AlertChange] = {
    import rows.sparkSession.implicits._
    rows
      .withWatermark("windowEnd", s"$watermarkMinutes minutes")
      .groupByKey(_.repo)
      .flatMapGroupsWithState(OutputMode.Update(), GroupStateTimeout.EventTimeTimeout())(update _)
  }

  /** One repo in one micro-batch: its new windows, or a timeout when it has had no window for a while. */
  def update(repo: String, rows: Iterator[RepoWindow], state: GroupState[OpenAlert]): Iterator[AlertChange] =
    if (state.hasTimedOut) {
      val closed = close(repo, state.get)
      state.remove()
      Iterator(closed)
    } else {
      val (open, changes) = onWindows(repo, state.getOption, rows.toSeq)
      open match {
        case Some(alert) if closeAt(alert).toEpochMilli >= state.getCurrentWatermarkMs() =>
          state.update(alert)
          state.setTimeoutTimestamp(closeAt(alert).toEpochMilli)
          changes.iterator
        case Some(alert) => // already past its closing time (can't happen with rows newer than the watermark)
          state.remove()
          (changes :+ close(repo, alert)).iterator
        case None =>
          if (state.exists) state.remove()
          changes.iterator
      }
    }

  /** Applies a repo's new windows (in any order) to its open alert. Returns the open alert afterwards and
    * the changes, in event-time order. A window at or before the last one processed is skipped.
    */
  def onWindows(repo: String, open: Option[OpenAlert], rows: Seq[RepoWindow]): (Option[OpenAlert], Seq[AlertChange]) = {
    val changes = ArrayBuffer.empty[AlertChange]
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
        current = current match {
          case Some(a) if spike =>
            val updated = a.copy(
              lastSpikeEnd = w.windowEnd,
              lastWindowStart = w.windowStart,
              latestScore = w.attention,
              peakScore = math.max(a.peakScore, w.attention)
            )
            changes += change(repo, AlertChangeKind.Updated, updated, w.windowEnd)
            Some(updated)
          case Some(a) if !w.windowEnd.isBefore(closeAt(a)) => // this quiet window is the last one needed
            changes += close(repo, a)
            None
          case Some(a) =>
            Some(a.copy(lastWindowStart = w.windowStart))
          case None if spike =>
            val opened = OpenAlert(
              start = w.windowStart,
              lastSpikeEnd = w.windowEnd,
              lastWindowStart = w.windowStart,
              latestScore = w.attention,
              peakScore = w.attention,
              baseline = rule.baseline(repo),
              rule = rule.name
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
  def close(repo: String, alert: OpenAlert): AlertChange =
    change(repo, AlertChangeKind.Closed, alert, closeAt(alert)).copy(status = AlertStatus.Closed, end = Some(alert.lastSpikeEnd))

  private def change(repo: String, kind: String, alert: OpenAlert, windowEnd: Instant): AlertChange =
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
      suspicious = false // F11 (STA-19)
    )
}

object Episodes {

  /** Q2's fields of the `alerts` document after a change. `durationMinutes` runs from the start to the end of
    * the last spiking window: `end` once closed, else the window that caused the change (a spiking one).
    */
  def toDoc(c: AlertChange): AlertDoc =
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
      starFarmShare = 0.0, // F11 (STA-19)
      updatedAt = c.windowEnd
    )
}
