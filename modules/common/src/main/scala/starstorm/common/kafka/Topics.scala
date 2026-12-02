package starstorm.common.kafka

/** A Kafka topic and how many partitions it is created with. */
final case class Topic(name: String, partitions: Int)

/** Every Kafka topic in the pipeline. On every topic the message key is the repo name ("owner/name"),
  * so all messages about one repo stay in order. Values are JSON; see documents/contracts.md.
  */
object Topics {

  /** [[starstorm.common.model.GhEvent]]: producer → Q1, Q2 (star-farm check), Q3. */
  val GithubEvents = Topic("github-events", partitions = 6)

  /** [[starstorm.common.model.RepoWindow]]: Q1 → Q2. Final per-repo window counts, attention > 0. */
  val RepoWindows = Topic("repo-windows", partitions = 6)

  /** [[starstorm.common.model.RepoToEnrich]]: Q1, Q2, Q3 → enricher. */
  val ReposToEnrich = Topic("repos-to-enrich", partitions = 3)

  /** [[starstorm.common.model.AlertChange]]: Q2 → LLM explainer. */
  val TrendAlerts = Topic("trend-alerts", partitions = 3)

  val All: Seq[Topic] = Seq(GithubEvents, RepoWindows, ReposToEnrich, TrendAlerts)

  /** Single broker on a laptop. */
  val ReplicationFactor: Short = 1
}
