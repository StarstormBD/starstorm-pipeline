package starstorm.producer

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.zip.GZIPOutputStream

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import starstorm.common.model.GhEvent
import starstorm.producer.source.{Clock, EventSink, Fetch, HourDownloader}

/** A clock that only moves when someone sleeps or calls `advance`, so a 24-hour replay runs instantly.
  *
  * @param start the date and time `now()` gives before the clock has moved
  */
final class FakeClock(start: Instant = Instant.parse("2026-12-09T00:00:00Z")) extends Clock {
  @volatile var nanos: Long = 0L
  override def nanoTime(): Long = nanos
  override def sleepNanos(n: Long): Unit = if (n > 0) nanos += n
  override def now(): Instant = start.plusNanos(nanos)
  def advanceSeconds(seconds: Double): Unit = nanos += (seconds * 1e9).toLong
}

/** One `waiting` call: the hour waited for, its expected time, whether delayed, and when (fake time). */
final case class Waiting(file: String, expectedAt: Instant, delayed: Boolean, at: Instant)

/** Keeps what a source sends, with the fake time at which each file was finished. */
final class RecordingSink(clock: FakeClock) extends EventSink {
  val events   = ArrayBuffer.empty[GhEvent]
  val files    = ArrayBuffer.empty[(String, Long)]
  val waitings = ArrayBuffer.empty[Waiting]
  override def send(event: GhEvent): Unit   = events += event
  override def fileDone(file: String): Unit = files += (file -> clock.nanos)
  override def waiting(nextFile: String, expectedAt: Instant, delayed: Boolean): Unit =
    waitings += Waiting(nextFile, expectedAt, delayed, clock.now())

  /** The fake date and time at which each file was finished. */
  def filesAt(start: Instant): Seq[(String, Instant)] = files.map { case (f, n) => f -> start.plusNanos(n) }.toSeq
}

/** GH Archive on a fake clock: each hour is published at a chosen time, or never. Records every request.
  *
  * @param clock the fake time that decides what is published yet
  */
final class FakeDownloader(clock: FakeClock) extends HourDownloader {
  private val published = mutable.Map.empty[String, (Instant, Seq[String])]
  val requests          = ArrayBuffer.empty[String]

  /** The next `failures` requests fail like a network error. */
  @volatile var failures = 0

  /** Hours whose first download arrives cut off (a damaged gzip). */
  val damagedOnce = mutable.Set.empty[String]

  /** Hour `label` is on GH Archive from `at`, with these raw lines. */
  def publish(label: String, at: Instant, lines: Seq[String]): Unit = published(label) = (at, lines)

  override def fetch(label: String, target: Path): Fetch = {
    requests += label
    if (failures > 0) { failures -= 1; Fetch.Failed("simulated network error") }
    else
      published.get(label) match {
        case Some((at, lines)) if !clock.now().isBefore(at) =>
          TestFiles.writeGz(target, lines)
          if (damagedOnce.remove(label)) {
            val bytes = Files.readAllBytes(target)
            Files.write(target, java.util.Arrays.copyOf(bytes, bytes.length / 2))
          }
          Fetch.Downloaded
        case _ => Fetch.NotPublished
      }
  }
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
