package starstorm.streaming.alerts

import java.io.ByteArrayInputStream

import scala.collection.mutable

import org.apache.spark.util.sketch.CountMinSketch

/** One star in Q2's star-farm check: `actor` starred `repo` in the window starting at `windowStartMs`. */
final case class Star(repo: String, actor: String, windowStartMs: Long)

/** A repo's stars in one window: distinct accounts, and how many of them were star farms then. */
final case class StarCount(stars: Long, farmStars: Long)

object StarCount {
  val None: StarCount = StarCount(0, 0)
}

/** One 5-minute window of the star-farm check, as kept in Q2's state: the window's Count-Min Sketch of
  * stars per account, and its distinct (repo, account) stars while Q2 may still need them.
  */
final case class StarWindow(windowStartMs: Long, sketch: Array[Byte], stars: Seq[StarPair])

final case class StarPair(repo: String, actor: String)

/** The star-farm check of F11 (FR-013, US4, ERD R11 and §7): which accounts starred 50 or more repos in the
  * last hour of event time, without a counter per account.
  *
  * Each 5-minute window gets its own Count-Min Sketch of stars per account. An account's stars in the hour
  * ending at a window's end are the sum of its estimates in that window's sketch and the 11 before it. A
  * Count-Min estimate is never below the true count, so the sum is not either; summing per-window
  * estimates is also never above the estimate of one merged sketch (a sum of minimums is at most the
  * minimum of the sums).
  *
  * A star counts once per (repo, account, window): an account that stars the same repo twice in a window
  * (or an event Kafka delivers twice) is one star.
  *
  * Sizes (ERD §7): ε = 0.001, δ = 0.01 → width ⌈e / ε⌉ = 2,719 and depth ⌈ln(1/δ)⌉ = 5. The accuracy runs
  * (`StarFarmExperiment` in `batch/eval`) compare other widths with the exact counts.
  */
object StarFarm {

  val Width = 2719
  val Depth = 5

  /** Fixed, so every window's sketch hashes alike and a restart rebuilds the same sketches. */
  val Seed = 7

  def newSketch(width: Int = Width, depth: Int = Depth): CountMinSketch = CountMinSketch.create(depth, width, Seed)

  def fromBytes(bytes: Array[Byte]): CountMinSketch = CountMinSketch.readFrom(new ByteArrayInputStream(bytes))

  /** An account's stars in the hour ending at the end of the window starting at `windowStartMs`: the sum
    * of its estimates in the `windowsPerHour` window sketches up to and including that window.
    */
  def hourCount(actor: String, windowStartMs: Long, windowMs: Long, sketch: Long => Option[CountMinSketch]): Long = {
    val windowsPerHour = (3600000L / windowMs).toInt
    (0 until windowsPerHour).iterator.map(k => sketch(windowStartMs - k * windowMs).fold(0L)(_.estimateCount(actor))).sum
  }
}

/** The star-farm windows of Q2's state, opened for one micro-batch: add the batch's stars, count a repo's
  * stars and star farms in a window, drop what is no longer needed, and store it again.
  *
  * @param windowMs        window length in milliseconds (5 minutes)
  * @param minStarsPerHour `starstorm.starFarm.minStarsPerHour`: an account with at least this many stars
  *                        in the last hour is a star farm
  */
final class StarWindows(windows: Seq[StarWindow], windowMs: Long, minStarsPerHour: Long) {

  private val sketches = mutable.Map.empty[Long, CountMinSketch]
  private val stars    = mutable.Map.empty[Long, mutable.Map[String, mutable.Set[String]]] // window → repo → accounts

  windows.foreach { w =>
    sketches(w.windowStartMs) = StarFarm.fromBytes(w.sketch)
    val byRepo = stars.getOrElseUpdate(w.windowStartMs, mutable.Map.empty)
    w.stars.foreach(p => byRepo.getOrElseUpdate(p.repo, mutable.Set.empty) += p.actor)
  }

  /** Adds a star. A (repo, account) pair already in the window, or a window whose stars were dropped
    * (older than Q2 still reads), changes nothing.
    */
  def add(star: Star): Unit =
    stars.get(star.windowStartMs).orElse(if (sketches.contains(star.windowStartMs)) None else Some(newWindow(star.windowStartMs))) match {
      case Some(byRepo) =>
        if (byRepo.getOrElseUpdate(star.repo, mutable.Set.empty).add(star.actor))
          sketches(star.windowStartMs).add(star.actor)
      case None => // the window's stars were already dropped: too late to count
    }

  private def newWindow(windowStartMs: Long): mutable.Map[String, mutable.Set[String]] = {
    sketches(windowStartMs) = StarFarm.newSketch()
    val byRepo = mutable.Map.empty[String, mutable.Set[String]]
    stars(windowStartMs) = byRepo
    byRepo
  }

  /** `repo`'s distinct stargazers in the window, and how many of them were star farms in the hour ending
    * at the window's end.
    */
  def count(repo: String, windowStartMs: Long): StarCount = {
    val actors = stars.get(windowStartMs).flatMap(_.get(repo)).getOrElse(mutable.Set.empty[String])
    StarCount(actors.size.toLong, actors.count(isFarm(_, windowStartMs)).toLong)
  }

  def isFarm(actor: String, windowStartMs: Long): Boolean =
    StarFarm.hourCount(actor, windowStartMs, windowMs, sketches.get) >= minStarsPerHour

  /** Drops what Q2 can no longer use once the watermark is at `watermarkMs`: rows for a window that ended
    * before the watermark are dropped as late, so its stars are not needed; a sketch is needed for the hour
    * before the oldest window still to come.
    */
  def prune(watermarkMs: Long): Unit = {
    val oldestToCome = watermarkMs - windowMs // a window starting here ends at the watermark: not late
    stars.keys.filter(_ < oldestToCome).toList.foreach(stars.remove)
    sketches.keys.filter(_ <= oldestToCome - 3600000L).toList.foreach(sketches.remove)
  }

  def isEmpty: Boolean = sketches.isEmpty

  /** Every window, to keep in Q2's state, oldest first. */
  def toState: Seq[StarWindow] =
    sketches.keys.toSeq.sorted.map { start =>
      val pairs = stars.get(start).toSeq.flatMap(_.toSeq.flatMap { case (repo, actors) => actors.toSeq.map(StarPair(repo, _)) })
      StarWindow(start, sketches(start).toByteArray, pairs)
    }
}
