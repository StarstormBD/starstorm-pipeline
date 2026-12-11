package starstorm.explainer.llm

import java.time.Duration

import scala.util.Try
import scala.util.control.NonFatal

import io.circe.Json
import io.circe.parser.parse
import org.slf4j.LoggerFactory
import sttp.client3._
import sttp.model.Uri

import starstorm.common.model.AlertCategory

/** [[LlmClient]] on Groq's OpenAI-compatible chat API (ERD §5): one call per repo, temperature 0, the answer as a
  * JSON object `{"category": ..., "reason": ...}`.
  *
  * The prompt gives the repo name, description, topics and the start of the README ([[GroqClient.MaxReadmeChars]]:
  * Groq's free tier allows a few thousand tokens per minute). The answer is checked: the category must be one of
  * [[AlertCategory]] (by id or by its name in the list, e.g. "dev tool"), and only the first sentence of the reason is
  * kept. Anything else is [[LlmResult.Invalid]]. Errors are [[LlmResult.Unavailable]]: a network error, a 5xx, a rate limit (429, with Groq's
  * `retry-after`) or a refused key (401/403): the alert is asked about again later, and nothing throws.
  *
  * The key is only sent in the `Authorization` header and never logged.
  */
final class GroqClient(
    apiKey: String,
    model: String,
    apiUrl: String = GroqClient.DefaultApiUrl,
    backend: SttpBackend[Identity, Any] = HttpClientSyncBackend()
) extends LlmClient {
  import GroqClient._

  private val log      = LoggerFactory.getLogger(getClass)
  private val endpoint = Uri.unsafeParse(apiUrl).addPath("chat", "completions")

  override def explain(text: RepoText): LlmResult = {
    val body = Json.obj(
      "model"           -> Json.fromString(model),
      "temperature"     -> Json.fromInt(0),
      "max_tokens"      -> Json.fromInt(200),
      "response_format" -> Json.obj("type" -> Json.fromString("json_object")),
      "messages" -> Json.arr(
        Json.obj("role" -> Json.fromString("system"), "content" -> Json.fromString(SystemPrompt)),
        Json.obj("role" -> Json.fromString("user"), "content"   -> Json.fromString(userPrompt(text)))
      )
    )
    val request = basicRequest
      .post(endpoint)
      .header("Authorization", s"Bearer $apiKey")
      .contentType("application/json")
      .body(body.noSpaces)
      .readTimeout(scala.concurrent.duration.Duration(60, "seconds"))
      .response(asStringAlways)

    val response =
      try Right(request.send(backend))
      catch { case NonFatal(e) => Left(e) }

    response match {
      case Left(e) => LlmResult.Unavailable(s"network error: ${e.getClass.getSimpleName}: ${Option(e.getMessage).getOrElse("")}")
      case Right(r) =>
        r.code.code match {
          case 200 =>
            answer(r.body) match {
              case Right(explanation) => LlmResult.Explained(explanation)
              case Left(why)          => LlmResult.Invalid(why)
            }
          case 429 => LlmResult.Unavailable("rate limit (HTTP 429)", retryAfter(r.header("retry-after")))
          case 400 if r.body.contains("json_validate_failed") => LlmResult.Invalid("Groq could not make valid JSON (json_validate_failed)")
          case 401 | 403 =>
            log.error(s"Groq refused the key (HTTP ${r.code.code}); check GROQ_API_KEY in .env")
            LlmResult.Unavailable(s"key refused (HTTP ${r.code.code})")
          case code if code >= 500 => LlmResult.Unavailable(s"Groq unavailable (HTTP $code)", retryAfter(r.header("retry-after")))
          case code =>
            log.error(s"Groq rejected the request (HTTP $code): ${snippet(r.body)}")
            LlmResult.Unavailable(s"request rejected (HTTP $code)")
        }
    }
  }

  override def close(): Unit = backend.close()

  override def toString: String = s"GroqClient($model, $apiUrl)"
}

object GroqClient {

  val DefaultApiUrl = "https://api.groq.com/openai/v1"

  /** README characters sent: about 1,000 tokens, so a call stays well inside the free tier's tokens per minute. */
  val MaxReadmeChars = 4000

  /** The list from ERD R10, as ids (what is stored) and names (what the model reads). */
  val Categories: Seq[(String, String)] = Seq(
    AlertCategory.AiAgent          -> "AI agent",
    AlertCategory.McpServerOrSkill -> "MCP server or Claude skill",
    AlertCategory.DevTool          -> "dev tool",
    AlertCategory.Security         -> "security",
    AlertCategory.LearningResource -> "learning resource",
    AlertCategory.Other            -> "other"
  )

  val SystemPrompt: String =
    "You label GitHub repositories that are suddenly gaining stars. Answer with a JSON object with exactly two " +
      "fields: \"category\" and \"reason\". \"category\" is exactly one of these ids: " +
      Categories.map { case (id, name) => s""""$id" ($name)""" }.mkString(", ") +
      ". Use \"other\" when none fits. \"reason\" is one sentence, at most 30 words, on what the repository is and " +
      "why developers would care about it now, based only on the text given."

  def userPrompt(text: RepoText): String = {
    val parts = Seq(
      Some(s"Repository: ${text.repo}"),
      text.description.map(_.trim).filter(_.nonEmpty).map(d => s"Description: $d"),
      Some(text.topics).filter(_.nonEmpty).map(t => s"Topics: ${t.mkString(", ")}"),
      text.readme.map(_.trim).filter(_.nonEmpty).map(r => s"README (start):\n${r.take(MaxReadmeChars)}")
    )
    parts.flatten.mkString("\n")
  }

  /** The explanation in a chat-completion response body, or why it can't be used. */
  def answer(body: String): Either[String, Explanation] =
    for {
      json    <- parse(body).left.map(_ => s"not JSON: ${snippet(body)}")
      content <- json.hcursor.downField("choices").downN(0).downField("message").downField("content").as[String].left.map(_ => "no message")
      fields  <- parse(stripFences(content)).left.map(_ => s"content not JSON: ${snippet(content)}")
      raw     <- fields.hcursor.downField("category").as[String].left.map(_ => "no category")
      category <- normalizeCategory(raw).toRight(s"category '$raw' is not on the list")
      reason  <- fields.hcursor.downField("reason").as[String].left.map(_ => "no reason").map(firstSentence)
      _       <- Either.cond(reason.nonEmpty, (), "empty reason")
    } yield Explanation(category, reason)

  /** An id ("dev_tool") or a name from the list ("Dev tool", "dev-tool"), in any case. */
  def normalizeCategory(raw: String): Option[String] = {
    def key(s: String) = s.trim.toLowerCase.replaceAll("[^a-z0-9]+", " ").trim
    Categories.collectFirst { case (id, name) if key(raw) == key(id) || key(raw) == key(name) => id }
  }

  /** The first sentence, whitespace collapsed, quotes trimmed, at most 300 characters. */
  def firstSentence(reason: String): String = {
    val flat  = reason.replaceAll("\\s+", " ").trim.stripPrefix("\"").stripSuffix("\"").trim
    val first = flat.split("(?<=[.!?])\\s+(?=[A-Z])", 2).head
    if (first.length <= 300) first else first.take(297).trim + "..."
  }

  private def stripFences(s: String): String =
    s.trim.stripPrefix("```json").stripPrefix("```").stripSuffix("```").trim

  private def retryAfter(header: Option[String]): Option[Duration] =
    header.flatMap(h => Try(math.ceil(h.trim.toDouble).toLong).toOption).filter(_ >= 0).map(Duration.ofSeconds)

  private def snippet(s: String): String = {
    val flat = s.replaceAll("\\s+", " ")
    if (flat.length <= 200) flat else flat.take(200) + "..."
  }
}
