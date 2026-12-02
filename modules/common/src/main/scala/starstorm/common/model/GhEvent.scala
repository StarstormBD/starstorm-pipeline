package starstorm.common.model

import java.time.Instant

/** One public GitHub event, trimmed by the producer to the fields we use.
  *
  * Kafka topic `github-events`, key = `repo`. Written by the producer (replay or live);
  * read by Q1, Q2 (star-farm check) and Q3. Contract: documents/contracts.md.
  *
  * @param id          GH Archive event id (`id`); used to drop duplicates
  * @param eventType   GH Archive event type (`type`), e.g. "WatchEvent"; see [[EventType]]
  * @param repo        repo name "owner/name" (`repo.name`)
  * @param actor       login of the user who caused the event (`actor.login`)
  * @param createdAt   original event time (`created_at`). Every window uses this, never arrival time
  * @param refType     CreateEvent only (`payload.ref_type`): "repository", "branch" or "tag"; see [[RefType]]
  * @param description CreateEvent only (`payload.description`): the repo's description, if it has one
  */
final case class GhEvent(
    id: String,
    eventType: String,
    repo: String,
    actor: String,
    createdAt: Instant,
    refType: Option[String] = None,
    description: Option[String] = None
)

object GhEvent {

  /** Bot accounts are dropped before any count (R2, FR-002). One rule for Q1, Q2 and Q3. */
  def isBot(actor: String): Boolean = actor.endsWith("[bot]")
}

/** GH Archive event types the pipeline treats specially. All other types pass through by name. */
object EventType {
  val Watch  = "WatchEvent" // a star
  val Fork   = "ForkEvent"
  val Create = "CreateEvent"
  val Push   = "PushEvent"
}

/** Values of [[GhEvent.refType]]. Only `Repository` means a new repo. */
object RefType {
  val Repository = "repository"
  val Branch     = "branch"
  val Tag        = "tag"
}
