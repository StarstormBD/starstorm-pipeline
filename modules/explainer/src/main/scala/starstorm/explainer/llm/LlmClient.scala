package starstorm.explainer.llm

import java.time.Duration

import starstorm.common.config.{LlmConfig, LlmProvider}
import starstorm.common.model.AlertCategory

/** What the LLM reads about a repo: its README, or its description when there is no README (ERD R10). */
final case class RepoText(repo: String, readme: Option[String], description: Option[String], topics: Seq[String]) {
  def isEmpty: Boolean = readme.forall(_.trim.isEmpty) && description.forall(_.trim.isEmpty)
}

/** The LLM's answer: one of [[AlertCategory]] and one sentence. */
final case class Explanation(category: String, reason: String) {
  require(AlertCategory.All(category), s"not a category: $category")
}

/** The outcome of one call. */
sealed trait LlmResult

object LlmResult {
  final case class Explained(explanation: Explanation) extends LlmResult

  /** No answer this time (LLM off, down, rate limit, bad key): ask again later.
    * `retryAfter` is how long the provider asked to wait, if it said.
    */
  final case class Unavailable(why: String, retryAfter: Option[Duration] = None) extends LlmResult

  /** The LLM answered, but not with one category from the list and a sentence. Asked again later, a few times. */
  final case class Invalid(why: String) extends LlmResult
}

/** The LLM explainer's model (F10, ERD §6.4): one category and one reason per repo. Chosen by `starstorm.llm`
  * ([[LlmClient.fromConfig]]). A failed call never throws: it is [[LlmResult.Unavailable]], and the alert is
  * shown without a reason until a later call works.
  */
trait LlmClient extends AutoCloseable {
  def explain(text: RepoText): LlmResult

  /** False for [[NoopLlmClient]]: the explainer then makes no calls at all. */
  def enabled: Boolean = true

  override def close(): Unit = ()
}

object LlmClient {

  /** `llm.provider`: `groq` needs `llm.model` and `GROQ_API_KEY`; `noop` gives alerts without a reason. */
  def fromConfig(config: LlmConfig): LlmClient = config.provider match {
    case LlmProvider.Noop => NoopLlmClient
    case LlmProvider.Groq =>
      require(config.model.trim.nonEmpty, "llm.provider = groq needs a model: set STARSTORM_LLM_MODEL in .env")
      val key = config.apiKey.map(_.trim).filter(_.nonEmpty)
      require(key.nonEmpty, "llm.provider = groq needs GROQ_API_KEY in .env")
      new GroqClient(key.get, config.model.trim)
    case other => throw new IllegalArgumentException(s"Unknown llm.provider '$other'; expected one of ${LlmProvider.All.mkString(", ")}")
  }
}

/** No LLM (`llm.provider = noop`): alerts appear without a category or reason (FR-012 fallback). */
object NoopLlmClient extends LlmClient {
  override def explain(text: RepoText): LlmResult = LlmResult.Unavailable("the LLM is off (llm.provider = noop)")
  override def enabled: Boolean                   = false
  override def toString: String                   = "NoopLlmClient"
}
