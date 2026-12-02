package starstorm.common.model

import java.time.Instant

/** A request to enrich one repo (fetch README, description and topics, then embed).
  *
  * Kafka topic `repos-to-enrich`, key = `repo`. Written by Q1 (new repos with a description),
  * Q3 (attention ≥ 10 in the last hour) and Q2 (alerted repos); read by the enricher.
  * The same repo may be requested many times; the enricher fetches it once ([[starstorm.common.enrich.EnrichedRepos]]).
  *
  * @param reason      why it was requested; see [[EnrichReason]]
  * @param description the description from the repo's CreateEvent, sent only with reason `description_only`
  * @param at          event time that triggered the request (window end, or the CreateEvent's `createdAt`)
  */
final case class RepoToEnrich(
    repo: String,
    reason: String,
    description: Option[String],
    at: Instant
)

/** Values of [[RepoToEnrich.reason]]. */
object EnrichReason {
  val Attention       = "attention"        // Q3: attention ≥ 10 over the last hour
  val Alert           = "alert"            // Q2: the repo has an alert
  val DescriptionOnly = "description_only" // Q1: new repo whose CreateEvent has a description; embed it, no GitHub call

  val All: Set[String] = Set(Attention, Alert, DescriptionOnly)
}
