package starstorm.producer.source

import java.io.IOException
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}
import java.time.temporal.ChronoUnit

import scala.util.control.NonFatal

import org.slf4j.LoggerFactory

/** Live mode (F13, R13): sends each new GH Archive hour as soon as it is published, then waits for the next.
  * It never returns; the producer stops it with Ctrl+C or `docker compose stop`.
  *
  * GH Archive publishes hour H a few minutes after it ends (H+1:05 in December 2026), so the pipeline runs
  * about an hour behind real time. Each hour file is downloaded into `dataDir` (where the nightly baselines
  * job also reads it), trimmed and sorted like the replay's ([[HourFile.load]]), and its events are sent
  * all at once, in event-time order. Nothing after the producer can tell which source is active
  * (constitution II).
  *
  * Waiting and late files:
  *  - while waiting, the sink hears about the next hour and when it is expected, about once a minute
  *  - a missing file is asked for again every `pollInterval`; from `delayedAfter` past its expected time it
  *    is reported as delayed
  *  - an hour that never arrives is skipped, with a warning, as soon as a later hour is published, so it
  *    never blocks the hours after it
  *  - a download that fails or a damaged file is retried; only the sink (Kafka) can stop the source
  *
  * @param dataDir      folder for the hour files (`starstorm.replay.dataDir`)
  * @param downloader   where files come from: data.gharchive.org, or a fake in tests
  * @param resumeAfter  the last hour fully sent by an earlier live run (`status.lastFile`); the source goes on
  *                     with the hour after it if that is less than `resumeWithin` old, so a restart leaves no gap
  * @param clock        real time; a fake clock in tests
  * @param pollInterval how often a missing file is asked for, and the status refreshed, while waiting
  * @param publishDelay how long after its hour ends a file is expected (measured: 5 minutes)
  * @param delayedAfter how late past its expected time a file is reported as delayed (R13: 30 minutes)
  * @param resumeWithin the oldest `resumeAfter` that is resumed from; an older one starts afresh
  */
final class GhArchiveLiveSource(
    dataDir: Path,
    downloader: HourDownloader,
    resumeAfter: Option[String] = None,
    clock: Clock = SystemClock,
    pollInterval: Duration = Duration.ofSeconds(60),
    publishDelay: Duration = GhArchiveLiveSource.PublishDelay,
    delayedAfter: Duration = Duration.ofMinutes(30),
    resumeWithin: Duration = Duration.ofHours(24)
) extends EventSource {

  private val log = LoggerFactory.getLogger(getClass)

  private val OneHour = Duration.ofHours(1)

  /** The hour for which "waiting" or "delayed" was last logged, so each is logged once per hour. */
  private var announcedWaiting: Option[Instant] = None
  private var announcedDelayed: Option[Instant] = None

  override def run(sink: EventSink): Unit = runWhile(sink)(keepGoing = true)

  /** [[run]], but stops as soon as `keepGoing` is false (checked before each round). For tests. */
  private[producer] def runWhile(sink: EventSink)(keepGoing: => Boolean): Unit = {
    Files.createDirectories(dataDir)
    removeLeftovers()
    var hour = firstHour()
    while (keepGoing) hour = round(hour, sink)
  }

  /** When the file of the hour starting at `hour` should be on GH Archive. */
  def expectedAt(hour: Instant): Instant = hour.plus(OneHour).plus(publishDelay)

  /** The first hour to send: the one after `resumeAfter` if that is recent enough, else the hour that ended
    * most recently (so the first events arrive within minutes of starting).
    */
  private[producer] def firstHour(): Instant = {
    val now         = clock.now()
    val latestEnded = now.truncatedTo(ChronoUnit.HOURS).minus(OneHour)
    resumeAfter.flatMap(label => HourFile.hourStartOf(label).map(label -> _)) match {
      case Some((label, last)) if last.plus(resumeWithin).isAfter(now) =>
        log.info(s"Live mode: resuming after $label, the last hour sent before the restart")
        last.plus(OneHour)
      case resume =>
        resume.foreach { case (label, _) => log.info(s"Live mode: the last hour sent ($label) is too old to resume from") }
        log.info(s"Live mode: starting with ${HourFile.labelOf(latestEnded)}, the hour that ended most recently")
        latestEnded
    }
  }

  /** One round for the hour starting at `hour`: send it if it is there, else wait a little. Returns the
    * hour to work on next.
    */
  private def round(hour: Instant, sink: EventSink): Instant = {
    val label    = HourFile.labelOf(hour)
    val expected = expectedAt(hour)
    val now      = clock.now()

    if (now.isBefore(expected)) {
      // Too early to ask: wait until the file is due, refreshing the status every pollInterval.
      announceWaiting(hour, expected)
      sink.waiting(label, expected, delayed = false)
      sleep(min(pollInterval, Duration.between(now, expected)))
      hour
    } else if (haveFile(hour)) {
      load(hour) match {
        case Some(loaded) =>
          send(loaded, expected, sink)
          val next = hour.plus(OneHour)
          // Say at once which hour comes next, so the status never shows an expected time already past.
          sink.waiting(HourFile.labelOf(next), expectedAt(next), isDelayed(next, clock.now()))
          next
        case None =>
          sleep(pollInterval) // damaged file, deleted: download it again next round
          hour
      }
    } else
      laterPublishedHour(hour, now) match {
        case Some(later) =>
          val skipped = Iterator.iterate(hour)(_.plus(OneHour)).takeWhile(_.isBefore(later)).map(HourFile.labelOf).toList
          log.warn(
            s"GH Archive never published ${skipped.mkString(", ")}; skipped, since ${HourFile.labelOf(later)} is already out. " +
              "Those hours are left empty."
          )
          later
        case None =>
          val delayed = isDelayed(hour, now)
          if (delayed && !announcedDelayed.contains(hour)) {
            announcedDelayed = Some(hour)
            log.warn(s"GH Archive file delayed: $label was expected at $expected and is still not published; still trying")
          }
          sink.waiting(label, expected, delayed)
          sleep(pollInterval)
          hour
      }
  }

  private def isDelayed(hour: Instant, now: Instant): Boolean = !now.isBefore(expectedAt(hour).plus(delayedAfter))

  /** The hour's file is in `dataDir`: it was there already (an earlier run, scripts/download-data.sh) or it
    * has just been downloaded.
    */
  private def haveFile(hour: Instant): Boolean = {
    val label = HourFile.labelOf(hour)
    val path  = pathOf(hour)
    Files.isRegularFile(path) || {
      val result =
        try downloader.fetch(label, path)
        catch { case NonFatal(e) => Fetch.Failed(s"${e.getClass.getSimpleName}: ${e.getMessage}") }
      result match {
        case Fetch.Downloaded   => log.info(s"Downloaded ${path.getFileName}"); true
        case Fetch.NotPublished => false
        case Fetch.Failed(why)  => log.warn(s"$label: download failed, trying again in ${pollInterval.getSeconds} s: $why"); false
      }
    }
  }

  /** The first hour after `hour` that is due by `now` and already published, if any. Asked only once the
    * next hour is due, so a file that is merely late costs no extra requests.
    */
  private def laterPublishedHour(hour: Instant, now: Instant): Option[Instant] =
    Iterator
      .iterate(hour.plus(OneHour))(_.plus(OneHour))
      .takeWhile(h => !now.isBefore(expectedAt(h)))
      .find(haveFile)

  /** Reads and sorts the hour. A damaged file (cut-off gzip) is deleted, to be downloaded again. */
  private def load(hour: Instant): Option[LoadedHour] = {
    val path = pathOf(hour)
    try Some(HourFile.load(path))
    catch {
      case e: IOException =>
        log.warn(s"${path.getFileName} is damaged (${e.getClass.getSimpleName}: ${e.getMessage}); deleted, downloading it again")
        Files.deleteIfExists(path)
        None
    }
  }

  /** Sends the whole hour at once, in event-time order: the hour is complete, so there is nothing to pace. */
  private def send(hour: LoadedHour, expected: Instant, sink: EventSink): Unit = {
    val started = clock.nanoTime()
    hour.events.foreach(sink.send)
    sink.fileDone(hour.file)
    val late = Duration.between(expected, clock.now())
    log.info(
      f"${hour.file}: ${hour.events.size}%,d events sent in ${(clock.nanoTime() - started) / 1e9}%.1f s, " +
        f"${hour.skippedLines} lines skipped; ${late.getSeconds / 60.0}%.0f min after the expected publication"
    )
  }

  private def announceWaiting(hour: Instant, expected: Instant): Unit =
    if (!announcedWaiting.contains(hour)) {
      announcedWaiting = Some(hour)
      log.info(s"Waiting for ${HourFile.labelOf(hour)}, expected on GH Archive at $expected")
    }

  private def pathOf(hour: Instant): Path = dataDir.resolve(HourFile.fileName(HourFile.labelOf(hour)))

  private def sleep(d: Duration): Unit = clock.sleepNanos(d.toNanos)

  private def min(a: Duration, b: Duration): Duration = if (a.compareTo(b) <= 0) a else b

  /** Temporary download files left behind when an earlier producer was killed mid-download. */
  private def removeLeftovers(): Unit = {
    val stream = Files.newDirectoryStream(dataDir, s".*${HttpHourDownloader.TempSuffix}")
    try stream.forEach(p => Files.deleteIfExists(p))
    finally stream.close()
  }
}

object GhArchiveLiveSource {

  /** GH Archive publishes an hour 5 minutes after it ends: hour 12:00–13:00 at 13:05:03–04 UTC (13 files
    * checked on 9 Dec 2026).
    */
  val PublishDelay: Duration = Duration.ofMinutes(5)
}
