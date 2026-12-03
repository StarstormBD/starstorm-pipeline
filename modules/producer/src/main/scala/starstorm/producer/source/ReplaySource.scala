package starstorm.producer.source

import java.nio.file.{Files, Path}
import java.time.{Instant, LocalDate, ZoneOffset}
import java.util.concurrent.{Executors, ThreadFactory}

import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future}

import org.slf4j.LoggerFactory

/** The test replay (F1): sends one day of GH Archive events from `dataDir`, hour 0 to 23, in event-time
  * order, at `speed` times real time (one GitHub hour in 60 / speed minutes). Then it returns.
  *
  * While hour H is being sent, hour H+1 is read and sorted on a background thread (4–8 s per file), so at
  * 50x (72 s per hour) there is no pause between hours. At most two hours are in memory (~200 MB).
  *
  * @param date    the GitHub day to replay, e.g. 2025-03-12
  * @param speed   S, 1 to 50 (checked by the config loader)
  * @param dataDir folder with the 24 hour files from scripts/download-data.sh
  * @param clock   real time in the producer; a fake clock in tests
  */
final class ReplaySource(date: LocalDate, speed: Int, dataDir: Path, clock: Clock = SystemClock) extends EventSource {

  private val log = LoggerFactory.getLogger(getClass)

  /** The 24 hour files of `date`, in order. */
  val files: IndexedSeq[Path] = (0 until 24).map(hour => HourFile.path(dataDir, date, hour))

  override def run(sink: EventSink): Unit = {
    checkFiles()

    // One background thread that loads the next hour while the current one is being sent.
    val loader = Executors.newSingleThreadExecutor(daemonThreads)
    implicit val loaderContext: ExecutionContext = ExecutionContext.fromExecutor(loader)
    try {
      // Hour 0 is loaded before the pacer starts, so the first events are not already late.
      log.info(s"Loading ${files.head.getFileName}")
      var current = HourFile.load(files.head)

      val githubStart = date.atStartOfDay(ZoneOffset.UTC).toInstant
      val pacer       = new Pacer(githubStart, speed, clock)
      log.info(f"Replaying $date from ${dataDir.toAbsolutePath} at ${speed}x: one GitHub hour every ${3600.0 / speed}%.1f s")

      var previousEnd = 0L // wall-clock nanoseconds (since the start) at which the previous hour ended
      for (hour <- 0 until 24) {
        val next = if (hour < 23) Some(Future(HourFile.load(files(hour + 1)))) else None
        val hourStart = githubStart.plusSeconds(hour * 3600L)
        previousEnd = sendHour(current, hourStart, previousEnd, pacer, sink)
        next.foreach { loading =>
          if (!loading.isCompleted) log.warn(s"${files(hour + 1).getFileName} is still loading; the replay waits for it")
          current = Await.result(loading, Duration.Inf)
        }
      }
      log.info(s"Replay of $date finished")
    } finally loader.shutdownNow()
  }

  /** Sends one hour's events on time, then waits for the end of the GitHub hour, so every hour takes
    * 60 / speed minutes of wall time and the next one starts on time. Returns when (in wall-clock
    * nanoseconds since the start) this hour ended.
    */
  private def sendHour(hour: LoadedHour, hourStart: Instant, previousEnd: Long, pacer: Pacer, sink: EventSink): Long = {
    var maxLagNanos = 0L

    hour.events.foreach { event =>
      val lag = pacer.waitFor(event.createdAt)
      if (lag > maxLagNanos) maxLagNanos = lag
      sink.send(event)
    }

    pacer.waitFor(hourStart.plusSeconds(3600))
    val end = pacer.elapsedNanos
    sink.fileDone(hour.file)

    // The evidence for US8 scenario 2: the wall time from the end of the previous hour to the end of
    // this one (one GitHub hour), against 60 / speed minutes.
    val took = (end - previousEnd) / 1e9
    log.info(
      f"${hour.file}: ${hour.events.size}%,d events in $took%.1f s (target ${3600.0 / speed}%.1f s at ${speed}x), " +
        f"max lag ${maxLagNanos / 1e9}%.2f s, ${hour.skippedLines} lines skipped"
    )
    end
  }

  /** Fails at start, before anything is sent, if a file of the day is missing. */
  private def checkFiles(): Unit = {
    val missing = files.filterNot(Files.isRegularFile(_))
    if (missing.nonEmpty)
      throw new IllegalStateException(
        s"The replay of $date needs ${files.size} files in ${dataDir.toAbsolutePath}; ${missing.size} are missing " +
          s"(first: ${missing.head.getFileName}). Download them with: scripts/download-data.sh $date"
      )
  }

  // Daemon threads don't keep the JVM alive when the producer stops.
  private val daemonThreads: ThreadFactory = (task: Runnable) => {
    val thread = new Thread(task, "hour-file-loader")
    thread.setDaemon(true)
    thread
  }
}
