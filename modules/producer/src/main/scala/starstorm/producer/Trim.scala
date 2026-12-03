package starstorm.producer

import java.time.Instant

import io.circe.Decoder

import starstorm.common.model.{EventType, GhEvent}

/** Turns one line of a GH Archive file (one raw event, about 3.3 KB of JSON) into a [[GhEvent]]
  * (about 150 bytes), keeping only the fields in documents/contracts.md:
  *
  * {{{
  *   GH Archive            GhEvent
  *   id                ->  id
  *   type              ->  eventType
  *   repo.name         ->  repo
  *   actor.login       ->  actor
  *   created_at        ->  createdAt     (the original event time; every window uses it)
  *   payload.ref_type  ->  refType       (CreateEvent only: "repository", "branch" or "tag")
  *   payload.description -> description  (CreateEvent only; None when null)
  * }}}
  *
  * Every event type is kept: filtering bots and choosing what counts is the streaming jobs' work (R2).
  */
object Trim {

  // For event types other than CreateEvent the two optional fields are simply empty.
  private val none: Decoder.Result[Option[String]] = Right(None)

  /** `Right(event)`, or `Left(reason)` when the line is not valid JSON or a required field is missing. */
  def parse(line: String): Either[String, GhEvent] = {
    // A for-comprehension over Either: each `<-` step either gives its value and goes on, or stops at the
    // first Left (the first thing that went wrong) and the whole block returns that Left.
    val result = for {
      json      <- io.circe.parser.parse(line)
      c          = json.hcursor // a cursor that walks into the JSON tree
      id        <- c.get[String]("id")
      eventType <- c.get[String]("type")
      repo      <- c.downField("repo").get[String]("name")
      actor     <- c.downField("actor").get[String]("login")
      createdAt <- c.get[Instant]("created_at") // "2025-03-12T15:00:00Z"
      isCreate   = eventType == EventType.Create
      payload    = c.downField("payload")
      // Option[String] turns a JSON null (or a missing field) into None, and a string into Some(string).
      refType     <- if (isCreate) payload.get[Option[String]]("ref_type") else none
      description <- if (isCreate) payload.get[Option[String]]("description") else none
    } yield GhEvent(
      id = id,
      // There are only 15 event types: intern() makes all events share one copy of each type name,
      // instead of ~280k separate strings per hour in memory.
      eventType = eventType.intern(),
      repo = repo,
      actor = actor,
      createdAt = createdAt,
      refType = refType,
      description = description
    )
    result.left.map(_.getMessage)
  }
}
