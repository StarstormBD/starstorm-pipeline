package starstorm.producer

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.zip.GZIPOutputStream

import scala.collection.mutable.ArrayBuffer

import starstorm.common.model.GhEvent
import starstorm.producer.source.{Clock, EventSink}

/** A clock that only moves when someone sleeps or calls `advance`, so a 24-hour replay runs instantly. */
final class FakeClock extends Clock {
  @volatile var now: Long = 0L
  override def nanoTime(): Long = now
  override def sleepNanos(nanos: Long): Unit = if (nanos > 0) now += nanos
  def advanceSeconds(seconds: Double): Unit = now += (seconds * 1e9).toLong
}

/** Keeps what a source sends, with the fake time at which each file was finished. */
final class RecordingSink(clock: FakeClock) extends EventSink {
  val events = ArrayBuffer.empty[GhEvent]
  val files  = ArrayBuffer.empty[(String, Long)]
  override def send(event: GhEvent): Unit      = events += event
  override def fileDone(file: String): Unit    = files += (file -> clock.now)
}

object TestFiles {

  /** Writes `lines` as a gzip file, like a GH Archive hour. */
  def writeGz(path: Path, lines: Seq[String]): Path = {
    val out = new GZIPOutputStream(Files.newOutputStream(path))
    try out.write(lines.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8))
    finally out.close()
    path
  }

  /** A minimal raw GH Archive event line with the real field layout. */
  def rawEvent(id: String, createdAt: Instant, eventType: String = "WatchEvent", repo: String = "owner/repo"): String =
    s"""{"id":"$id","type":"$eventType","actor":{"id":1,"login":"some-user"},"repo":{"id":2,"name":"$repo"},""" +
      s""""payload":{"action":"started"},"public":true,"created_at":"$createdAt"}"""
}
