package starstorm.streaming.attention

import org.apache.spark.sql.Dataset
import org.apache.spark.sql.functions.{col, lit, window}

import starstorm.common.model.{EnrichReason, EventType, GhEvent, RepoToEnrich}
import starstorm.streaming.windows.WindowCounts

/** The counting step of Q3 (F5, STA-17), as a plain DataFrame function so it runs on a stream (the job) and
  * on a static Dataset (tests). Takes cleaned events ([[starstorm.streaming.windows.EventStream.clean]]).
  */
object AttentionScores {

  /** Only stars and forks count towards attention, so Q3 drops every other event before it keeps any state
    * (the duplicate check included).
    */
  def starsAndForks(events: Dataset[GhEvent]): Dataset[GhEvent] =
    events.where(col("eventType").isin(EventType.Watch, EventType.Fork))

  /** FR-007, R5: each repo's attention (stars + 2 × forks, distinct non-bot users) over a `windowMinutes`
    * window of event time that slides every `slideMinutes`; every (repo, window) with attention ≥ `threshold`
    * becomes a `repos-to-enrich` request with reason `attention`, at the window's end.
    *
    * On a stream in append mode, each (repo, window) is emitted once, when the watermark passes the window's
    * end. A repo that stays busy is requested again for each later window it qualifies in; the enricher
    * fetches it once.
    */
  def requests(events: Dataset[GhEvent], windowMinutes: Int, slideMinutes: Int, threshold: Long): Dataset[RepoToEnrich] = {
    import events.sparkSession.implicits._
    starsAndForks(events)
      .groupBy(window(col("createdAt"), s"$windowMinutes minutes", s"$slideMinutes minutes"), col("repo"))
      .agg(WindowCounts.distinctUsers(EventType.Watch).as("stars"), WindowCounts.distinctUsers(EventType.Fork).as("forks"))
      .where(WindowCounts.attention(col("stars"), col("forks")) >= threshold)
      .select(
        col("repo"),
        lit(EnrichReason.Attention).as("reason"),
        lit(null).cast("string").as("description"),
        col("window.end").as("at")
      )
      .as[RepoToEnrich]
  }
}
