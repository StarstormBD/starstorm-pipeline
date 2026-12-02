package starstorm.common.model

import java.time.Instant

/** A change to one alert (spike episode): opened, updated or closed.
  *
  * Kafka topic `trend-alerts`, key = `repo`. Written by Q2 each time it writes the alert to
  * MongoDB `alerts`; read by the LLM explainer. Carries the alert's state after the change,
  * so the explainer does not need to read `alerts` first.
  *
  * @param alertId     `_id` of the alert in `alerts`; see [[starstorm.common.mongo.Ids.alert]]
  * @param change      what happened; see [[AlertChangeKind]]
  * @param status      state after the change; see [[AlertStatus]]
  * @param start       start of the first spiking window
  * @param end         end of the last spiking window; set only once the alert is closed
  * @param windowEnd   end of the window that caused this change (event time)
  * @param latestScore attention score of the latest spiking window
  * @param peakScore   highest attention score in the episode so far
  * @param baseline    the repo's mean attention per 5 minutes; None under the fixed rule or with no baseline
  * @param rule        spike rule that opened the alert; see [[SpikeRuleName]]
  * @param suspicious  more than half of the episode's stars so far come from star-farm accounts (F11)
  */
final case class AlertChange(
    alertId: String,
    repo: String,
    change: String,
    status: String,
    start: Instant,
    end: Option[Instant],
    windowEnd: Instant,
    latestScore: Long,
    peakScore: Long,
    baseline: Option[Double],
    rule: String,
    suspicious: Boolean
)

/** Values of [[AlertChange.change]]. */
object AlertChangeKind {
  val Opened  = "opened"
  val Updated = "updated"
  val Closed  = "closed"

  val All: Set[String] = Set(Opened, Updated, Closed)
}

/** Values of `status` in [[AlertChange]] and [[AlertDoc]]. */
object AlertStatus {
  val Active = "active"
  val Closed = "closed"

  val All: Set[String] = Set(Active, Closed)
}

/** Names of the spike rules: `rule` in alerts, and `starstorm.spike.rule` in config. */
object SpikeRuleName {
  val Baseline = "baseline" // ≥ ratio × baseline and ≥ minScore (or ≥ minScore with no baseline)
  val Fixed    = "fixed"    // ≥ fixedMinScore, no baselines needed

  val All: Set[String] = Set(Baseline, Fixed)
}

/** The fixed list of LLM categories (R10). `category` in [[AlertExplanation]]. */
object AlertCategory {
  val AiAgent          = "ai_agent"
  val McpServerOrSkill = "mcp_server_or_claude_skill"
  val DevTool          = "dev_tool"
  val Security         = "security"
  val LearningResource = "learning_resource"
  val Other            = "other"

  val All: Set[String] = Set(AiAgent, McpServerOrSkill, DevTool, Security, LearningResource, Other)
}
