package starstorm.common.kafka

import io.circe.{Decoder, Encoder, Printer}
import io.circe.generic.semiauto.{deriveDecoder, deriveEncoder}
import io.circe.parser.decode

import starstorm.common.model.{AlertChange, GhEvent, RepoToEnrich, RepoWindow}

/** JSON for the Kafka messages, for the plain JVM services (producer, enricher, explainer).
  * Spark jobs don't need the codecs: they use `from_json(col, Encoders.product[T].schema)` and
  * `to_json(struct(...), Json.SparkOptions)`, which give the same JSON text (checked in STA-6).
  *
  * Follows documents/contracts.md: field names as in the case classes, times as ISO-8601 UTC strings,
  * empty `Option` fields left out.
  *
  * {{{
  *   val value: String = Json.write(event)                        // GhEvent -> JSON
  *   val back: Either[io.circe.Error, GhEvent] = Json.read[GhEvent](value)
  * }}}
  * Only the four contract messages can be written or read; no import is needed.
  */
object Json {

  /** A Kafka message type with its JSON encoder and decoder. Instances exist only for the contract messages. */
  final class Message[A] private (val encoder: Encoder[A], val decoder: Decoder[A])

  object Message {
    implicit val ghEvent: Message[GhEvent]           = new Message(deriveEncoder[GhEvent], deriveDecoder[GhEvent])
    implicit val repoWindow: Message[RepoWindow]     = new Message(deriveEncoder[RepoWindow], deriveDecoder[RepoWindow])
    implicit val repoToEnrich: Message[RepoToEnrich] = new Message(deriveEncoder[RepoToEnrich], deriveDecoder[RepoToEnrich])
    implicit val alertChange: Message[AlertChange]   = new Message(deriveEncoder[AlertChange], deriveDecoder[AlertChange])
  }

  /** Options for Spark's `to_json` so its times match the contract ("2025-03-12T15:05:00Z").
    * Without them Spark writes "2025-03-12T15:05:00.000Z" (still readable by everyone, just not identical).
    * Use with the Spark session in UTC.
    */
  val SparkOptions: Map[String, String] = Map("timestampFormat" -> "yyyy-MM-dd'T'HH:mm:ssXXX")

  private val printer = Printer.noSpaces.copy(dropNullValues = true)

  /** The message as one line of JSON, without empty optional fields. */
  def write[A](message: A)(implicit m: Message[A]): String = printer.print(m.encoder(message))

  /** Parses one message. Missing optional fields become `None`. */
  def read[A](json: String)(implicit m: Message[A]): Either[io.circe.Error, A] = decode[A](json)(m.decoder)
}
