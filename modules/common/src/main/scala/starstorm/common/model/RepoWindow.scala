package starstorm.common.model

import java.time.Instant

/** One repo's counts in one 5-minute event-time window, final once the watermark passes the window's end.
  *
  * Written by Q1 to two places with the same fields:
  *  - Kafka topic `repo-windows` (key = `repo`), streamed by Q2 to open, update and close alerts;
  *  - MongoDB collection `repo_windows` (as [[RepoWindowDoc]]), kept as history.
  *
  * Q1 emits each (repo, window) once, in append mode, and only when `attention` > 0.
  * Counts are after dropping bots and duplicate event ids.
  *
  * @param windowStart  inclusive start of the window (event time)
  * @param windowEnd    exclusive end, `windowStart` + 5 minutes
  * @param eventsByType events in the window per [[EventType]] name, e.g. "WatchEvent" -> 12
  * @param stars        distinct users who starred the repo in the window
  * @param forks        distinct users who forked the repo in the window
  * @param attention    [[Attention.score]] of `stars` and `forks`
  */
final case class RepoWindow(
    repo: String,
    windowStart: Instant,
    windowEnd: Instant,
    eventsByType: Map[String, Long],
    stars: Long,
    forks: Long,
    attention: Long
)

/** The attention score, used by the top 10, alerts and enrichment alike (ERD §3). */
object Attention {

  /** Stars + 2 × forks, each counted as distinct non-bot users. */
  def score(stars: Long, forks: Long): Long = stars + 2 * forks
}
