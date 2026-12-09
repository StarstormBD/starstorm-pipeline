package starstorm.producer.source

import java.time.{Duration, Instant}
import java.util.concurrent.TimeUnit

/** Wall-clock time, behind a trait so tests can pass a fake clock and "replay" 24 hours in milliseconds. */
trait Clock {

  /** A point in time in nanoseconds. Only differences mean something (like `System.nanoTime`). */
  def nanoTime(): Long

  def sleepNanos(nanos: Long): Unit

  /** The current date and time (UTC). Live mode uses it to know which GH Archive hour is due. */
  def now(): Instant
}

/** The real clock. `nanoTime` is monotonic: it never jumps when the computer's time is changed. */
object SystemClock extends Clock {
  override def nanoTime(): Long = System.nanoTime()
  override def sleepNanos(nanos: Long): Unit = if (nanos > 0) TimeUnit.NANOSECONDS.sleep(nanos)
  override def now(): Instant = Instant.now()
}

/** Decides when each event is sent so that GitHub time runs `speed` times faster than real time (US8).
  *
  * An event that happened `d` after `githubStart` is sent `d / speed` after the pacer was created.
  * At speed 50, an event at 15:30:00 (15.5 h after midnight) is sent 15.5 h / 50 = 18.6 min after the
  * start, and each GitHub hour takes 60 / 50 min = 72 s.
  *
  * Send times are absolute (counted from the start), not "sleep the gap since the previous event". If
  * the producer falls behind (a slow send, a garbage-collection pause), the next events go out without
  * sleeping until it has caught up, so small delays never add up over the day.
  *
  * @param githubStart the GitHub time that matches the moment the pacer is created (the replay day at 00:00 UTC)
  * @param speed       S, 1 to 50
  */
final class Pacer(githubStart: Instant, speed: Int, clock: Clock) {
  require(speed >= 1, s"speed must be >= 1, was $speed")

  private val wallStart = clock.nanoTime()

  /** Sleeps until `eventTime` is due. Returns how late it is in nanoseconds: 0 if on time, more if
    * the producer is behind (then it does not sleep at all).
    */
  def waitFor(eventTime: Instant): Long = {
    val due = wallStart + Pacer.wallOffset(githubStart, eventTime, speed).toNanos
    val now = clock.nanoTime()
    if (due > now) {
      clock.sleepNanos(due - now)
      0L
    } else now - due
  }

  /** Wall-clock nanoseconds since the pacer was created. */
  def elapsedNanos: Long = clock.nanoTime() - wallStart
}

object Pacer {

  /** How long after the start of the replay an event at `eventTime` must be sent: (eventTime − githubStart) / speed.
    * The heart of US8: one GitHub hour becomes 60 / speed minutes.
    */
  def wallOffset(githubStart: Instant, eventTime: Instant, speed: Int): Duration =
    Duration.between(githubStart, eventTime).dividedBy(speed.toLong)
}
