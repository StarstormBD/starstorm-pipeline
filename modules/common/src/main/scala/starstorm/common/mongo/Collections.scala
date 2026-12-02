package starstorm.common.mongo

import java.time.Instant

/** Every MongoDB collection name. Document shapes: starstorm.common.model and documents/contracts.md. */
object Collections {
  val Windows     = "windows"      // WindowDoc, Q1
  val RepoWindows = "repo_windows" // RepoWindowDoc, Q1
  val Repos       = "repos"        // RepoActivity (Q1) + RepoEnrichment (enricher)
  val Alerts      = "alerts"       // AlertDoc (Q2) + AlertExplanation (LLM explainer)
  val Baselines   = "baselines"    // BaselineDoc, baselines batch
  val EvalRuns    = "eval_runs"    // EvalRunDoc, accuracy tool
  val LshConfig   = "lsh_config"   // LshConfigDoc, enricher (once)
  val Insights    = "insights"     // InsightDoc, insights batch
  val Status      = "status"       // StatusDoc, producer

  val All: Seq[String] = Seq(Windows, RepoWindows, Repos, Alerts, Baselines, EvalRuns, LshConfig, Insights, Status)
}

/** Builders for `_id` values. Every `_id` is deterministic, so writing the same result twice (for example
  * after a streaming restart replays a micro-batch) replaces the document instead of adding a duplicate.
  *
  * Times are written with `Instant.toString` (ISO-8601, UTC, always with seconds), e.g. "2025-03-12T15:05:00Z".
  * To build the same string in Spark SQL, run the session in UTC (`spark.sql.session.timeZone=UTC`) and use
  * `date_format(col, Ids.SparkTimeFormat)`.
  */
object Ids {

  /** Spark SQL `date_format` pattern that gives the same string as `Instant.toString` for whole seconds, in UTC. */
  val SparkTimeFormat = "yyyy-MM-dd'T'HH:mm:ss'Z'"

  /** `windows`: the window start, e.g. "2025-03-12T15:05:00Z". */
  def window(windowStart: Instant): String = windowStart.toString

  /** `repo_windows`: repo and window start, e.g. "microsoft/typescript-go|2025-03-12T15:05:00Z". */
  def repoWindow(repo: String, windowStart: Instant): String = s"$repo|$windowStart"

  /** `alerts`: repo and the start of the episode's first spiking window. */
  def alert(repo: String, start: Instant): String = s"$repo|$start"

  /** `eval_runs`: structure, dataset and the parameter setting (sorted by name),
    * e.g. "bloom|2025-03-12|fpp=0.01,n=50000.0".
    */
  def evalRun(structure: String, dataset: String, params: Map[String, Double]): String =
    s"$structure|$dataset|" + params.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString(",")

  /** `insights`: query name and time range. */
  def insight(query: String, from: Instant, to: Instant): String = s"$query|$from|$to"

  /** `lsh_config` has a single document with this `_id`. */
  val LshConfig = "lsh"

  /** `status` has a single document with this `_id`. */
  val ProducerStatus = "producer"
}
