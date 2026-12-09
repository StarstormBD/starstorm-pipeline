package starstorm.producer

import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.util.control.NonFatal

import org.slf4j.LoggerFactory

import starstorm.common.model.{GhEvent, StatusDoc}
import starstorm.common.mongo.Ids
import starstorm.producer.source.EventSink

/** Where the producer's events go: each event to Kafka, and now and then the `status` document.
  *
  * The status is written at start, every 5 s of wall time while events are sent, after each hour file
  * (once Kafka has stored all its events, so `lastFile` really means "fully published"), in live mode about
  * once a minute while waiting for the next file, and when the producer stops.
  *
  * @param source          "replay" or "live" ([[starstorm.common.model.SourceName]])
  * @param speed           the replay speed; None in live mode
  * @param initialLastFile live mode after a restart: the last hour the earlier run sent, kept in the status
  *                        until this run finishes an hour
  */
final class ProducerSink(
    publisher: KafkaPublisher,
    status: StatusWriter,
    source: String,
    speed: Option[Int],
    initialLastFile: Option[String] = None,
    statusEveryNanos: Long = TimeUnit.SECONDS.toNanos(5)
) extends EventSink {

  private val log = LoggerFactory.getLogger(getClass)

  // @volatile: also read by the shutdown hook, which runs on another thread.
  @volatile private var githubTime: Option[Instant]         = None
  @volatile private var lastFile: Option[String]            = initialLastFile
  @volatile private var nextFileExpectedAt: Option[Instant] = None
  @volatile private var delayed                             = false
  @volatile private var sent                                = 0L
  private var lastStatusAt                                  = System.nanoTime()

  /** Events passed to Kafka so far. */
  def eventsSent: Long = sent

  /** The first status write. Unlike later ones it is not caught: if MongoDB can't be reached at start,
    * the producer stops with a clear error instead of running without a status.
    */
  def start(): Unit = status.write(currentStatus())

  override def send(event: GhEvent): Unit = {
    publisher.send(event)
    sent += 1
    githubTime = Some(event.createdAt)
    if (System.nanoTime() - lastStatusAt >= statusEveryNanos) writeStatus()
  }

  override def fileDone(file: String): Unit = {
    publisher.flush() // every event of the file is now stored by Kafka
    lastFile = Some(file)
    delayed = false   // this file is no longer late; the live source then reports the next one
    writeStatus()
  }

  override def waiting(nextFile: String, expectedAt: Instant, delayed: Boolean): Unit = {
    nextFileExpectedAt = Some(expectedAt)
    this.delayed = delayed
    writeStatus()
  }

  /** Updates the status document. A failure is only logged: the badge is less important than the events. */
  def writeStatus(): Unit = {
    lastStatusAt = System.nanoTime()
    try status.write(currentStatus())
    catch { case NonFatal(e) => log.warn(s"Could not update the status document: ${e.getMessage}") }
  }

  private def currentStatus(): StatusDoc =
    StatusDoc(
      _id = Ids.ProducerStatus,
      source = source,
      speed = speed,
      githubTime = githubTime,
      lastFile = lastFile,
      nextFileExpectedAt = nextFileExpectedAt, // live mode only
      delayed = delayed,                       // live mode only
      updatedAt = Instant.now()
    )
}
