package starstorm.streaming.windows

import java.time.Instant

import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoder, Encoders}
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.expressions.{Aggregator, UserDefinedFunction}
import org.apache.spark.sql.functions._

import starstorm.common.model.{Attention, EnrichReason, EventType, GhEvent, RefType, RepoScore, RepoToEnrich, RepoWindow}

/** One window's top 10s, as stored in `windows` (STA-16). Empty lists: no repo had stars or forks. */
final case class WindowTop10(windowStart: Instant, top10Approx: Seq[RepoScore], top10Exact: Seq[RepoScore])

/** The counting steps of Q1 (F2), as plain DataFrame functions so the same code runs on a stream (the job)
  * and on a static Dataset (tests). All take cleaned events ([[EventStream.clean]]).
  */
object WindowCounts {

  /** Each repo's counts in each `windowMinutes` tumbling window of event time (ERD §3), one row per
    * (repo, window) with at least one event, attention 0 included.
    *
    * On a stream in append mode, a window's rows are emitted once, when the watermark passes the window's
    * end, and all rows of one window come out in the same micro-batch (the watermark is one value for the
    * whole query). [[WindowsSink]] relies on that to total each window.
    */
  def repoWindows(events: Dataset[GhEvent], windowMinutes: Int): Dataset[RepoWindow] = {
    import events.sparkSession.implicits._
    events
      .groupBy(window(col("createdAt"), s"$windowMinutes minutes"), col("repo"))
      .agg(
        countByType(col("eventType")).as("eventsByType"),
        distinctUsers(EventType.Watch).as("stars"),
        distinctUsers(EventType.Fork).as("forks")
      )
      .select(
        col("repo"),
        col("window.start").as("windowStart"),
        col("window.end").as("windowEnd"),
        col("eventsByType"),
        col("stars"),
        col("forks"),
        attention(col("stars"), col("forks")).as("attention")
      )
      .as[RepoWindow]
  }

  /** Distinct users with events of `eventType` in a group (bots are already gone after [[EventStream.clean]]).
    * `collect_set` ignores the nulls that other event types give. Stars, forks: used by Q1 and Q3.
    */
  def distinctUsers(eventType: String): Column =
    size(collect_set(when(col("eventType") === eventType, col("actor")))).cast("long")

  /** STA-15: HyperLogLog++ estimate of the distinct users (`approx_count_distinct`), with relative standard
    * deviation `rsd`. In a streaming aggregation its state is one fixed-size sketch per window.
    */
  def usersApprox(rsd: Double): Column = approx_count_distinct(col("actor"), rsd)

  /** STA-15: the exact number of distinct users, for the comparison. `countDistinct` isn't allowed in a
    * streaming aggregation, so it is the size of the set of logins (which the state then holds in full).
    */
  val usersExact: Column = size(collect_set(col("actor"))).cast("long")

  /** STA-15 (R2, FR-003): per `windowMinutes` window of event time, the distinct active users across all
    * repos (one number per window, not per repo), approximate and exact: `windowStart`, `windowEnd`,
    * `distinctUsersApprox`, `distinctUsersExact`. One row per window, emitted once the watermark passes its end.
    */
  def windowUsers(events: Dataset[GhEvent], windowMinutes: Int, rsd: Double): DataFrame =
    events
      .groupBy(window(col("createdAt"), s"$windowMinutes minutes"))
      .agg(usersApprox(rsd).as("distinctUsersApprox"), usersExact.as("distinctUsersExact"))
      .select(
        col("window.start").as("windowStart"),
        col("window.end").as("windowEnd"),
        col("distinctUsersApprox"),
        col("distinctUsersExact")
      )

  /** STA-16 (R3, FR-004): per window, the exact top 10 and the Count-Min Sketch top 10 ([[Top10]]) of the
    * repos with attention > 0. Runs on a micro-batch (static Dataset) that holds whole windows; every window
    * in it gets a row, with empty lists when no repo had stars or forks ("no activity").
    */
  def windowTop10(rows: Dataset[RepoWindow], epsilon: Double, delta: Double): Dataset[WindowTop10] = {
    import rows.sparkSession.implicits._
    val (width, depth) = (Top10.width(epsilon), Top10.depth(delta))
    rows
      .groupByKey(_.windowStart)
      .mapGroups { (windowStart, inWindow) =>
        val scores = inWindow.map(w => RepoScore(w.repo, w.attention)).toVector
        WindowTop10(windowStart, Top10.approx(scores, width, depth), Top10.exact(scores))
      }
  }

  /** Per window, from all of its [[repoWindows]] rows: `windowStart`, `windowEnd`, `totalEvents` and
    * `eventsByType` across every repo. Runs on a micro-batch (static Dataset) that holds whole windows.
    */
  def windowTotals(rows: Dataset[RepoWindow]): DataFrame =
    rows
      .select(col("windowStart"), col("windowEnd"), explode(col("eventsByType")).as(Seq("eventType", "events")))
      .groupBy("windowStart", "windowEnd", "eventType")
      .agg(sum("events").as("events"))
      .groupBy("windowStart", "windowEnd")
      .agg(
        sum("events").as("totalEvents"),
        map_from_entries(collect_list(struct(col("eventType"), col("events")))).as("eventsByType")
      )

  /** Q1's requests for new repos (ERD §6.1): a CreateEvent of a repository that carries a description,
    * sent to `repos-to-enrich` with reason `description_only` so the enricher can embed it with no
    * GitHub call. `at` is the CreateEvent's time.
    */
  def newRepoRequests(events: Dataset[GhEvent]): Dataset[RepoToEnrich] = {
    import events.sparkSession.implicits._
    events
      .where(
        col("eventType") === EventType.Create &&
          col("refType") === RefType.Repository &&
          length(trim(col("description"))) > 0
      )
      .select(
        col("repo"),
        lit(EnrichReason.DescriptionOnly).as("reason"),
        col("description"),
        col("createdAt").as("at")
      )
      .as[RepoToEnrich]
  }

  /** [[Attention.score]] as a Spark function: one rule for the top 10, alerts and enrichment. */
  val attention: UserDefinedFunction = udf((stars: Long, forks: Long) => Attention.score(stars, forks))

  /** Counts events per event type name, as a map. Works in a streaming aggregation: its buffer is kept in
    * the state store, one small map per (repo, window).
    */
  object EventsByType extends Aggregator[String, Map[String, Long], Map[String, Long]] {
    override def zero: Map[String, Long] = Map.empty
    override def reduce(counts: Map[String, Long], eventType: String): Map[String, Long] =
      counts.updated(eventType, counts.getOrElse(eventType, 0L) + 1L)
    override def merge(a: Map[String, Long], b: Map[String, Long]): Map[String, Long] =
      b.foldLeft(a) { case (acc, (eventType, n)) => acc.updated(eventType, acc.getOrElse(eventType, 0L) + n) }
    override def finish(counts: Map[String, Long]): Map[String, Long] = counts
    override def bufferEncoder: Encoder[Map[String, Long]] = ExpressionEncoder[Map[String, Long]]()
    override def outputEncoder: Encoder[Map[String, Long]] = ExpressionEncoder[Map[String, Long]]()
  }

  private val countByType: UserDefinedFunction = udaf(EventsByType, Encoders.STRING)
}
