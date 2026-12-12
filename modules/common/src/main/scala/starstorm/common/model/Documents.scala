package starstorm.common.model

import java.time.Instant

// MongoDB document shapes, one case class per collection (or per writer, where a collection has two).
// Collection names and `_id` builders: starstorm.common.mongo. Contract: documents/contracts.md.
//
// Rule: every field has exactly one writer. Where a collection has two writers (`repos`, `alerts`),
// each writer has its own case class and updates only its own fields ($set, upsert), so neither
// overwrites the other.

// ---------------------------------------------------------------------------------------------
// windows: one document per 5-minute window. Writer: Q1.

/** One repo and its attention score in a window's top 10. */
final case class RepoScore(repo: String, attention: Long)

/** @param _id                 [[starstorm.common.mongo.Ids.window]]
  * @param totalEvents         events in the window after dropping bots and duplicates
  * @param eventsByType        those events per [[EventType]] name
  * @param distinctUsersApprox distinct active users across all repos, HyperLogLog++
  * @param distinctUsersExact  the same, exact (for the accuracy comparison)
  * @param top10Approx         top 10 by attention, Count-Min Sketch + top-k heap (attention = CMS estimate)
  * @param top10Exact          top 10 by exact attention
  */
final case class WindowDoc(
    _id: String,
    windowStart: Instant,
    windowEnd: Instant,
    totalEvents: Long,
    eventsByType: Map[String, Long],
    distinctUsersApprox: Long,
    distinctUsersExact: Long,
    top10Approx: Seq[RepoScore],
    top10Exact: Seq[RepoScore]
)

// ---------------------------------------------------------------------------------------------
// repo_windows: one document per (repo, window) with attention > 0. Writer: Q1.

/** The MongoDB copy of a [[RepoWindow]], plus its `_id` ([[starstorm.common.mongo.Ids.repoWindow]]). */
final case class RepoWindowDoc(
    _id: String,
    repo: String,
    windowStart: Instant,
    windowEnd: Instant,
    eventsByType: Map[String, Long],
    stars: Long,
    forks: Long,
    attention: Long
)

object RepoWindowDoc {
  def from(w: RepoWindow): RepoWindowDoc =
    RepoWindowDoc(
      _id = starstorm.common.mongo.Ids.repoWindow(w.repo, w.windowStart),
      repo = w.repo,
      windowStart = w.windowStart,
      windowEnd = w.windowEnd,
      eventsByType = w.eventsByType,
      stars = w.stars,
      forks = w.forks,
      attention = w.attention
    )
}

// ---------------------------------------------------------------------------------------------
// repos: one document per repo, updated in place. Two writers: Q1 (activity) and the enricher.

/** The fields of a `repos` document that Q1 writes. All computed from the repo's `repo_windows` rows.
  *
  * @param _id           the repo name "owner/name"
  * @param firstSeen     earliest `windowStart` of the repo's windows
  * @param lastSeen      latest `windowEnd` of the repo's windows
  * @param totalStars    sum of `stars` over the repo's windows
  * @param totalForks    sum of `forks` over the repo's windows
  * @param peakAttention highest `attention` in any one window
  */
final case class RepoActivity(
    _id: String,
    firstSeen: Instant,
    lastSeen: Instant,
    totalStars: Long,
    totalForks: Long,
    peakAttention: Long
)

/** The fields of a `repos` document that the enricher writes.
  *
  * @param _id          the repo name "owner/name"
  * @param enrichStatus see [[EnrichStatus]]
  * @param enrichedAt   wall-clock time of the GitHub fetch (None for description-only)
  * @param readme       README text; None if not fetched yet, missing, or the repo is not found
  * @param description  from GitHub, or from the CreateEvent for description-only repos
  * @param topics       GitHub topics; empty if none or not fetched
  * @param embedding    384 numbers (all-MiniLM-L6-v2) of the searchable text; None if not searchable
  * @param textSource   which text was embedded; see [[TextSource]]
  * @param lshBands     the 16 LSH band keys of `embedding` ([[LshConfigDoc.bandKey]]); indexed
  */
final case class RepoEnrichment(
    _id: String,
    enrichStatus: String,
    enrichedAt: Option[Instant],
    readme: Option[String],
    description: Option[String],
    topics: Seq[String],
    embedding: Option[Seq[Double]],
    textSource: Option[String],
    lshBands: Seq[String]
)

/** Values of [[RepoEnrichment.enrichStatus]]. */
object EnrichStatus {
  val Pending  = "pending"   // requested, not fetched yet (description-only repos stay here until enriched)
  val Fetched  = "fetched"   // README, description and topics stored
  val NotFound = "not_found" // GitHub says the repo no longer exists (deleted or renamed)

  val All: Set[String] = Set(Pending, Fetched, NotFound)
}

/** Values of [[RepoEnrichment.textSource]]. */
object TextSource {
  val Readme      = "readme"
  val Description = "description" // description only, no README yet

  val All: Set[String] = Set(Readme, Description)
}

// ---------------------------------------------------------------------------------------------
// alerts: one document per spike episode. Two writers: Q2 (the alert) and the LLM explainer.

/** The fields of an `alerts` document that Q2 writes. Same meaning as in [[AlertChange]].
  *
  * @param _id             [[starstorm.common.mongo.Ids.alert]]
  * @param durationMinutes `end` (or the latest spiking window's end while active) minus `start`
  * @param starFarmShare   share of the episode's stars so far that come from star-farm accounts (0 to 1)
  * @param suspicious      `starFarmShare` > 0.5
  * @param updatedAt       end of the window that last changed the alert (event time)
  */
final case class AlertDoc(
    _id: String,
    repo: String,
    status: String,
    start: Instant,
    end: Option[Instant],
    durationMinutes: Long,
    latestScore: Long,
    peakScore: Long,
    baseline: Option[Double],
    rule: String,
    suspicious: Boolean,
    starFarmShare: Double,
    updatedAt: Instant
)

/** The fields of an `alerts` document that the LLM explainer writes. Missing until the LLM answers.
  *
  * @param _id         same `_id` as the [[AlertDoc]]
  * @param category    one of [[AlertCategory]]
  * @param reason      one sentence on why the repo is trending
  * @param explainedAt wall-clock time of the LLM answer
  */
final case class AlertExplanation(
    _id: String,
    category: String,
    reason: String,
    explainedAt: Instant
)

// ---------------------------------------------------------------------------------------------
// baselines: one document per repo with any attention in the 2 baseline days. Writer: baselines batch.

/** @param _id             the repo name "owner/name"
  * @param meanAttention   mean attention per 5-minute window over all `windows` windows (zeros included)
  * @param stddevAttention standard deviation over the same windows
  * @param windows         number of 5-minute windows averaged over (576 for 2 full days)
  * @param days            the days used, e.g. Seq("2025-03-10", "2025-03-11")
  * @param computedAt      wall-clock time of the batch run
  */
final case class BaselineDoc(
    _id: String,
    meanAttention: Double,
    stddevAttention: Double,
    windows: Long,
    days: Seq[String],
    computedAt: Instant
)

// ---------------------------------------------------------------------------------------------
// eval_runs: one document per structure × parameter setting. Writer: the accuracy tool (F8).

/** Memory and time of one side (approximate or exact) of an accuracy run. */
final case class Cost(memoryBytes: Long, timeMs: Long)

/** @param _id          [[starstorm.common.mongo.Ids.evalRun]]; re-running the same setting replaces it
  * @param structure    see [[Structure]]
  * @param params       the parameter setting, e.g. Map("epsilon" -> 0.001, "delta" -> 0.01)
  * @param metric       the error measure; see [[ErrorMetric]]
  * @param error        the main error value (a mean when there is one value per window)
  * @param extraMetrics other values, e.g. Map("p95" -> 0.031)
  * @param dataset      what it ran on, e.g. "2025-03-12"
  * @param runAt        wall-clock time of the run
  */
final case class EvalRunDoc(
    _id: String,
    structure: String,
    params: Map[String, Double],
    metric: String,
    error: Double,
    extraMetrics: Map[String, Double],
    approx: Cost,
    exact: Cost,
    dataset: String,
    runAt: Instant
)

/** Values of [[EvalRunDoc.structure]], one per probabilistic structure and owner. */
object Structure {
  val Hll         = "hll"           // Ahmed: distinct users per window
  val CmsTop10    = "cms_top10"     // Ahmed: top 10 repos per window
  val CmsStarFarm = "cms_star_farm" // Remaa: stars per account
  val Bloom       = "bloom"         // Omar: already enriched?
  val Lsh         = "lsh"           // Reem: similar repos

  val All: Set[String] = Set(Hll, CmsTop10, CmsStarFarm, Bloom, Lsh)
}

/** Values of [[EvalRunDoc.metric]]. */
object ErrorMetric {
  val RelativeError     = "relative_error"      // hll
  val Top10Overlap      = "top10_overlap"       // cms_top10: |approx ∩ exact| out of 10
  val CountError        = "count_error"         // cms_star_farm: per-account relative count error
  val FalsePositiveRate = "false_positive_rate" // bloom
  val RecallAt10        = "recall_at_10"        // lsh

  val All: Set[String] = Set(RelativeError, Top10Overlap, CountError, FalsePositiveRate, RecallAt10)
}

// ---------------------------------------------------------------------------------------------
// lsh_config: exactly one document. Writer: the enricher, once. Also read by the future Python API.

/** The random hyperplanes for LSH. Scala (enricher) and Python (API) must compute identical band keys.
  *
  * Band b (0 to `bands` − 1) uses hyperplanes b × `rowsPerBand` until (b + 1) × `rowsPerBand` − 1, in order.
  * Bit i of the band is '1' when dot(hyperplane, embedding) ≥ 0, else '0'.
  *
  * @param _id         always [[starstorm.common.mongo.Ids.LshConfig]]
  * @param seed        random seed the hyperplanes were drawn with
  * @param dim         embedding size, 384
  * @param bands       16
  * @param rowsPerBand 8 bits per band (bands × rowsPerBand = 128 hyperplanes)
  * @param hyperplanes `bands` × `rowsPerBand` vectors of `dim` numbers
  */
final case class LshConfigDoc(
    _id: String,
    seed: Long,
    dim: Int,
    bands: Int,
    rowsPerBand: Int,
    hyperplanes: Seq[Seq[Double]],
    createdAt: Instant
)

object LshConfigDoc {

  /** A band key as stored in `repos.lshBands`: band index, a dash, the band's bits. E.g. "3-10110010". */
  def bandKey(band: Int, bits: String): String = s"$band-$bits"
}

// ---------------------------------------------------------------------------------------------
// insights: one document per insight query and time range. Writer: the insights batch (F7).

/** @param _id  [[starstorm.common.mongo.Ids.insight]]
  * @param query see [[InsightQuery]]
  * @param from  start of the time range covered (event time)
  * @param to    end of the time range covered (event time)
  * @param rows  the result; the row type depends on `query`
  */
final case class InsightDoc[R](
    _id: String,
    query: String,
    from: Instant,
    to: Instant,
    computedAt: Instant,
    rows: Seq[R]
)

/** Values of [[InsightDoc.query]] (US7). */
object InsightQuery {
  val PeakHours     = "peak_hours"     // rows: PeakHourRow
  val TrendDuration = "trend_duration" // rows: TrendDurationRow
  val TopCategories = "top_categories" // rows: CategoryCountRow
  val TrendingLead  = "trending_lead"  // rows: TrendingLeadRow

  val All: Set[String] = Set(PeakHours, TrendDuration, TopCategories, TrendingLead)
}

/** Events of one type in one hour of the day (UTC, 0 to 23). A type with no events in an hour has no row.
  *
  * @param windows 5-minute windows stored for that hour: 12 when it is complete. The last windows of a
  *                replay stay open (no later event closes them), so compare hours by `events / windows`.
  */
final case class PeakHourRow(hour: Int, eventType: String, events: Long, windows: Int)

/** How long one alert lasted: from its start until it closed. Alerts still active are left out. */
final case class TrendDurationRow(repo: String, alertId: String, start: Instant, end: Instant, durationMinutes: Long)

/** Alerts per LLM category.
  *
  * @param category one of [[AlertCategory]], or [[CategoryCountRow.Unexplained]]
  */
final case class CategoryCountRow(category: String, alerts: Long)

object CategoryCountRow {

  /** Alerts the LLM has not explained: no answer yet, or a repo with no README and no description. */
  val Unexplained = "unexplained"
}

/** One repo of GitHub's Trending page (all languages, "today") on the day or the day after, against our alerts.
  * The page is only known from archived snapshots, a few a day, so times are when it was first seen there.
  *
  * @param repo            the repo name as on the Trending page
  * @param firstTrendingAt first snapshot that lists it; snapshots start the day before
  * @param alreadyTrending listed before the day started, so whether we were earlier can't be known
  * @param peakAttention   highest attention in one 5-minute window of the day (0 with no star or fork)
  * @param alertId         its first alert of the day; None if it never alerted
  * @param alertStart      that alert's start
  * @param hoursEarlier    `firstTrendingAt` - `alertStart` in hours, negative if Trending was first. An upper
  *                        bound, since the repo was listed some time before the snapshot. None without an alert
  *                        or when `alreadyTrending`
  */
final case class TrendingLeadRow(
    repo: String,
    firstTrendingAt: Instant,
    alreadyTrending: Boolean,
    peakAttention: Long,
    alertId: Option[String],
    alertStart: Option[Instant],
    hoursEarlier: Option[Double]
)

// ---------------------------------------------------------------------------------------------
// status: exactly one document. Writer: the producer. Read by the future web badge.

/** What the producer is doing, for the read-only badge (R9, R13).
  *
  * @param _id                always [[starstorm.common.mongo.Ids.ProducerStatus]]
  * @param source             see [[SourceName]]
  * @param speed              replay speed (1 to 50); None in live mode
  * @param githubTime         event time reached so far
  * @param lastFile           last GH Archive hour fully published, e.g. "2025-03-12-15"
  * @param nextFileExpectedAt live mode: when the next hourly file should appear
  * @param delayed            live mode: the next file is more than 30 minutes late
  * @param updatedAt          wall-clock time of this update
  */
final case class StatusDoc(
    _id: String,
    source: String,
    speed: Option[Int],
    githubTime: Option[Instant],
    lastFile: Option[String],
    nextFileExpectedAt: Option[Instant],
    delayed: Boolean,
    updatedAt: Instant
)

/** Values of [[StatusDoc.source]] and `starstorm.source` in config. */
object SourceName {
  val Replay = "replay"
  val Live   = "live"

  val All: Set[String] = Set(Replay, Live)
}
