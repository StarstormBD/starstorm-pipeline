package starstorm.explainer

import java.time.{Clock, Duration, Instant}

import scala.collection.mutable

import org.slf4j.LoggerFactory

import starstorm.common.model.{AlertExplanation, EnrichStatus}
import starstorm.explainer.llm.{LlmClient, LlmResult, RepoText}

/** An alert that has no category or reason yet. */
final case class PendingAlert(alertId: String, repo: String)

/** What the enricher has stored for a repo: its status (None while it has no enricher fields) and its text. */
final case class RepoRecord(enrichStatus: Option[String], text: RepoText)

/** The `alerts` side of the explainer. */
trait AlertStore {

  /** Alerts with no explanation yet. */
  def unexplained(): Seq[PendingAlert]

  /** Sets `category`, `reason` and `explainedAt` on the alert; false if there is no such alert. */
  def save(explanation: AlertExplanation): Boolean
}

/** The `repos` side: what the enricher stored for a repo, if anything. */
trait RepoTexts {
  def lookup(repo: String): Option[RepoRecord]
}

/** The LLM explainer's work (F10, FR-012, US3 scenarios 4 and 5): every alert without an explanation waits in a list
  * until its repo has text and the LLM answers, then gets one category and one reason in `alerts`.
  *
  *  - '''Text.''' The README, or the description when there is none (ERD R10). Until the enricher has fetched the
  *    repo (status missing or `pending`), the alert waits: the README is on its way, since Q2 asks for it when it
  *    opens the alert. After `textWait` it goes ahead with the description, if there is one. A repo fetched or
  *    `not_found` with neither text can't be explained: the alert stays without a reason.
  *  - '''LLM off or failing.''' With `NoopLlmClient` nothing is called; the alerts stay in the list. A failed call
  *    (down, rate limit, bad key) pauses every call: for the time the provider asked, else `firstBackoff`, doubling up
  *    to `maxBackoff`. Nothing is dropped, so when the LLM is back (or the service restarts with `llm.provider =
  *    groq`), the waiting alerts get their reasons (US3 scenario 4).
  *  - '''Answer off the list.''' Asked again after `textRetry`, up to `maxInvalidAnswers` times.
  *  - '''One call per repo.''' The answer is kept for the run: a repo's later alerts reuse it.
  *  - '''Pace.''' At least `minInterval` between calls (Groq's free tier allows about 30 calls a minute).
  *
  * Not thread-safe; [[ExplainerMain]] calls it from its one thread.
  */
final class Explainer(
    llm: LlmClient,
    alerts: AlertStore,
    repos: RepoTexts,
    clock: Clock = Clock.systemUTC(),
    sleeper: Duration => Unit = d => Thread.sleep(d.toMillis),
    minInterval: Duration = Duration.ofSeconds(2),
    textRetry: Duration = Duration.ofMinutes(1),
    textWait: Duration = Duration.ofMinutes(30),
    firstBackoff: Duration = Duration.ofSeconds(10),
    maxBackoff: Duration = Duration.ofMinutes(10),
    maxInvalidAnswers: Int = 3
) {
  private val log = LoggerFactory.getLogger(getClass)

  private final class Waiting(val repo: String, val since: Instant) {
    var notBefore: Instant = since
    var invalidAnswers     = 0
  }

  private val waiting     = mutable.LinkedHashMap.empty[String, Waiting] // alertId → state, oldest first
  private val answers     = mutable.Map.empty[String, (String, String)]  // repo → (category, reason)
  private var pausedUntil = Instant.MIN
  private var backoff     = firstBackoff
  private var lastCall    = Instant.MIN
  private val counts      = mutable.LinkedHashMap("explained" -> 0L, "calls" -> 0L, "failed calls" -> 0L, "no text" -> 0L, "gave up" -> 0L)

  /** Alerts still waiting for an explanation. */
  def pending: Seq[PendingAlert] = waiting.toSeq.map { case (id, w) => PendingAlert(id, w.repo) }

  /** Totals so far: explained, calls, failed calls, no text, gave up. */
  def totals: Map[String, Long] = counts.toMap

  /** Adds an alert to the list (an alert already in it is left as it is). */
  def add(alert: PendingAlert): Unit =
    if (!waiting.contains(alert.alertId)) waiting(alert.alertId) = new Waiting(alert.repo, clock.instant())

  /** Adds every alert of `alerts` that has no explanation yet: at startup, and now and then to catch any missed. */
  def refresh(): Int = {
    val before = waiting.size
    alerts.unexplained().foreach(add)
    waiting.size - before
  }

  /** Works through the alerts that are due, until `budget` has passed, the LLM fails, or none is due. Returns how
    * many were explained.
    */
  def step(budget: Duration = Duration.ofSeconds(20)): Int = {
    val until     = clock.instant().plus(budget)
    var explained = 0
    var go        = llm.enabled && !clock.instant().isBefore(pausedUntil)
    val due       = waiting.toSeq.filter { case (_, w) => !clock.instant().isBefore(w.notBefore) }.iterator
    while (go && due.hasNext && clock.instant().isBefore(until)) {
      val (alertId, w) = due.next()
      answers.get(w.repo) match {
        case Some((category, reason)) => if (save(alertId, w, category, reason)) explained += 1
        case None =>
          textFor(alertId, w).foreach { text =>
            call(text) match {
              case LlmResult.Explained(e) =>
                answers(w.repo) = (e.category, e.reason)
                backoff = firstBackoff
                if (save(alertId, w, e.category, e.reason)) explained += 1
              case LlmResult.Invalid(why) =>
                w.invalidAnswers += 1
                if (w.invalidAnswers >= maxInvalidAnswers) {
                  log.warn(s"Gave up on $alertId after ${w.invalidAnswers} answers off the list (last: $why); it stays without a reason")
                  waiting -= alertId
                  counts("gave up") += 1
                } else {
                  log.info(s"Answer off the list for ${w.repo} ($why); asking again later")
                  w.notBefore = clock.instant().plus(textRetry)
                }
              case LlmResult.Unavailable(why, retryAfter) =>
                val wait = retryAfter.getOrElse(backoff)
                pausedUntil = clock.instant().plus(wait)
                if (retryAfter.isEmpty) backoff = min(backoff.multipliedBy(2), maxBackoff)
                counts("failed calls") += 1
                log.warn(s"LLM unavailable: $why. ${waiting.size} alert(s) wait; trying again in ${wait.getSeconds} s")
                go = false
            }
          }
      }
    }
    explained
  }

  /** The text to send, or None for now (`notBefore` moved on, or the alert dropped when there is no text at all). */
  private def textFor(alertId: String, w: Waiting): Option[RepoText] = {
    val now    = clock.instant()
    val record = repos.lookup(w.repo)
    val status = record.flatMap(_.enrichStatus)
    val text   = record.map(_.text).filterNot(_.isEmpty)
    val fetched = status.exists(s => s == EnrichStatus.Fetched || s == EnrichStatus.NotFound)
    if (fetched && text.isEmpty) {
      log.info(s"No README or description for ${w.repo} (${status.get}); $alertId stays without a reason")
      waiting -= alertId
      counts("no text") += 1
      None
    } else if (fetched || (text.nonEmpty && !now.isBefore(w.since.plus(textWait)))) text
    else {
      w.notBefore = now.plus(textRetry) // the enricher hasn't fetched it yet
      None
    }
  }

  private def call(text: RepoText): LlmResult = {
    val next = if (lastCall == Instant.MIN) clock.instant() else lastCall.plus(minInterval)
    val wait = Duration.between(clock.instant(), next)
    if (!wait.isNegative && !wait.isZero) sleeper(wait)
    lastCall = clock.instant()
    counts("calls") += 1
    llm.explain(text)
  }

  private def save(alertId: String, w: Waiting, category: String, reason: String): Boolean = {
    val saved = alerts.save(AlertExplanation(alertId, category, reason, clock.instant()))
    if (saved) {
      waiting -= alertId
      counts("explained") += 1
      log.info(s"""$alertId: $category, "$reason"""")
    } else w.notBefore = clock.instant().plus(textRetry) // Q2 hasn't written it yet
    saved
  }

  private def min(a: Duration, b: Duration): Duration = if (a.compareTo(b) <= 0) a else b
}
