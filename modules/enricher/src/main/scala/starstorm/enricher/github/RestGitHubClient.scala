package starstorm.enricher.github

import java.nio.charset.StandardCharsets
import java.time.{Clock, Duration, Instant}

import scala.util.control.NonFatal

import io.circe.parser.parse
import org.slf4j.LoggerFactory
import sttp.client3._
import sttp.model.Uri

/** [[GitHubClient]] on the GitHub REST API: 2 calls per repo, `/repos/{owner}/{repo}` (description, topics),
  * then `/repos/{owner}/{repo}/readme` (the README as raw text).
  *
  * '''Tokens.''' Up to 4 tokens (5,000 calls per hour each), from `github.tokens` in `.env`. Each call uses the
  * token with the most calls left, read from GitHub's `x-ratelimit-remaining` and `x-ratelimit-reset` headers.
  * With no token it calls anonymously (60 calls per hour). A token GitHub refuses (401) is dropped. Tokens never
  * appear in logs or messages: a token is named by its position ("token 2 of 4").
  *
  * '''Rate limit.''' When every token is used up, `fetch` waits (with `sleeper`) until the earliest reset, then
  * goes on: enrichment pauses, the service stays up (spec.md edge cases). A secondary rate limit (403/429 with
  * `retry-after`, or a "rate limit" message) rests that token for the time GitHub asks (60 s when it doesn't say).
  *
  * '''Not found.''' Only answers that clearly say the repo is gone under this name: 404 and 410 (deleted), a
  * redirect (renamed: redirects are not followed, so the old name counts as not found, ERD §4), 451 (blocked for
  * legal reasons) and a 403 whose body says "Repository access blocked" or carries GitHub's `block` object
  * (blocked by GitHub). A 404 on `/readme` only means the repo has no README.
  *
  * '''GitHub unavailable.''' Network errors, 5xx, any other 403 and an answer that can't be read are retried
  * without limit, waiting `firstBackoff`, then twice as long each time up to `maxBackoff`. `fetch` only returns once
  * GitHub answered, so the caller's message is never skipped or committed because GitHub was down. The waits go
  * through `sleeper`; `EnricherMain` gives one that keeps the Kafka consumer polling and ends when it stops.
  *
  * '''Rejected.''' Any other 4xx (e.g. 400, 422) is the same for every retry: [[GitHubRejected]].
  *
  * Not thread-safe; the enricher calls it from one thread.
  */
final class RestGitHubClient(
    tokens: Seq[String],
    apiUrl: String = RestGitHubClient.DefaultApiUrl,
    backend: SttpBackend[Identity, Any] = HttpClientSyncBackend(),
    clock: Clock = Clock.systemUTC(),
    sleeper: Duration => Unit = d => Thread.sleep(d.toMillis),
    firstBackoff: Duration = Duration.ofSeconds(2),
    maxBackoff: Duration = Duration.ofMinutes(5)
) extends GitHubClient
    with AutoCloseable {
  import RestGitHubClient._

  require(!firstBackoff.isNegative && !firstBackoff.isZero, "firstBackoff must be > 0")
  require(maxBackoff.compareTo(firstBackoff) >= 0, "maxBackoff must be >= firstBackoff")

  private val log  = LoggerFactory.getLogger(getClass)
  private val base = Uri.unsafeParse(apiUrl)

  private val slots: Vector[TokenSlot] =
    if (tokens.isEmpty) Vector(new TokenSlot(1, None))
    else tokens.toVector.zipWithIndex.map { case (t, i) => new TokenSlot(i + 1, Some(t)) }

  if (tokens.isEmpty)
    log.warn("No GitHub token (GITHUB_TOKENS is empty): calling anonymously, 60 calls per hour")

  private var calls = 0L

  /** HTTP calls made so far, retries included. */
  def callsMade: Long = calls

  override def fetch(repo: String): GitHubResult = {
    val (owner, name) = splitRepo(repo)
    val repoUri       = base.addPath("repos", owner, name)

    get(repo, repoUri, JsonMediaType, parseRepo) match {
      case None => GitHubResult.NotFound
      case Some((description, topics)) =>
        val readme = get(repo, repoUri.addPath("readme"), RawMediaType, bytes => Some(new String(bytes, StandardCharsets.UTF_8)))
        GitHubResult.Found(GitHubRepo(readme, description, topics)) // readme None: the repo has no README
    }
  }

  override def close(): Unit = backend.close()

  override def toString: String =
    s"RestGitHubClient(${if (tokens.isEmpty) "anonymous" else s"${tokens.size} token(s)"}, $apiUrl)"

  /** One GET, through rate limits and outages: `Some(decoded 200 body)`, or None when GitHub says the resource
    * is gone. A 200 that `decode` can't read counts as GitHub unavailable.
    */
  private def get[A](repo: String, uri: Uri, accept: String, decode: Array[Byte] => Option[A]): Option[A] = {
    var failures = 0
    var backoff  = firstBackoff
    var since    = Option.empty[Instant]
    var result   = Option.empty[Option[A]]

    def unavailable(what: String): Unit = {
      failures += 1
      val start = since.getOrElse { val now = clock.instant(); since = Some(now); now }
      val message = s"GitHub unavailable for $repo: $what (failure $failures, since $start); " +
        s"retrying the same request in ${backoff.getSeconds} s, the message is not skipped"
      if (failures >= ErrorAfterFailures) log.error(message) else log.warn(message)
      sleeper(backoff)
      backoff = if (backoff.multipliedBy(2).compareTo(maxBackoff) > 0) maxBackoff else backoff.multipliedBy(2)
    }

    while (result.isEmpty) {
      val slot = chooseSlot()
      val request = basicRequest
        .get(uri)
        .header("Accept", accept)
        .header("User-Agent", UserAgent)
        .header("X-GitHub-Api-Version", ApiVersion)
        .followRedirects(false)
        .readTimeout(scala.concurrent.duration.Duration(30, "seconds"))
        .response(asByteArrayAlways)
      val authorized = slot.token.fold(request)(t => request.header("Authorization", s"Bearer $t"))

      calls += 1
      val response =
        try Right(authorized.send(backend))
        catch { case NonFatal(e) => Left(e) }

      response match {
        case Left(e) => unavailable(s"network error: ${describe(e)}")
        case Right(r) =>
          slot.update(r.header("x-ratelimit-remaining"), r.header("x-ratelimit-reset"))
          val code = r.code.code
          code match {
            case 200 =>
              decode(r.body) match {
                case Some(a) => result = Some(Some(a))
                case None    => unavailable(s"HTTP 200 that can't be read: ${snippet(r.body)}")
              }
            case 404 | 410 | 451       => result = Some(None)
            case 301 | 302 | 307 | 308 => result = Some(None) // renamed: the old name fails
            case 401 =>
              slot.refused = true
              log.error(s"GitHub refused token ${slot.label} (401 Bad credentials); it is no longer used")
            case 403 | 429 if code == 429 || isRateLimited(r, slot) =>
              val wait = retryAfter(r)
              wait.foreach(w => slot.restUntil(clock.instant().plus(w)))
              if (wait.isEmpty && !slot.usedUp(clock.instant())) slot.restUntil(clock.instant().plus(DefaultSecondaryWait))
              log.warn(s"GitHub rate limit on token ${slot.label} ($code); it rests until ${slot.resetAt}")
            case 403 if isBlocked(r.body) => result = Some(None) // "Repository access blocked"
            case 403                      => unavailable(s"HTTP 403 (not a rate limit, not a blocked repo): ${snippet(r.body)}")
            case c if c >= 400 && c < 500 => throw new GitHubRejected(repo, c, snippet(r.body))
            case c                        => unavailable(s"HTTP $c")
          }
      }
    }
    result.get
  }

  /** The usable token with the most calls left. When all are used up, waits for the earliest reset. */
  private def chooseSlot(): TokenSlot = {
    var chosen: Option[TokenSlot] = None
    while (chosen.isEmpty) {
      val usable = slots.filterNot(_.refused)
      if (usable.isEmpty)
        throw new NoUsableToken(s"GitHub refused all ${slots.size} token(s) (401); check GITHUB_TOKENS in .env")
      val now   = clock.instant()
      val ready = usable.filterNot(_.usedUp(now))
      if (ready.nonEmpty) chosen = Some(ready.maxBy(_.remaining.getOrElse(Int.MaxValue)))
      else {
        val until = usable.map(_.resetAt).min
        val wait  = Duration.between(now, until).plus(ResetMargin)
        log.warn(
          s"GitHub rate limit: all ${usable.size} token(s) used up; enrichment paused until $until " +
            s"(${math.max(1L, wait.toMinutes)} min). Counts and alerts go on; READMEs arrive late"
        )
        sleeper(wait)
        log.info("GitHub rate limit reset: enrichment resumes")
      }
    }
    chosen.get
  }

  private def isRateLimited(r: Response[Array[Byte]], slot: TokenSlot): Boolean =
    slot.usedUp(clock.instant()) || retryAfter(r).isDefined ||
      new String(r.body, StandardCharsets.UTF_8).toLowerCase.contains("rate limit")

  private def retryAfter(r: Response[Array[Byte]]): Option[Duration] =
    r.header("retry-after").flatMap(s => scala.util.Try(s.trim.toLong).toOption).map(Duration.ofSeconds)

  /** Description and topics from `/repos/{owner}/{repo}`; None if the body is not JSON. */
  private def parseRepo(body: Array[Byte]): Option[(Option[String], Seq[String])] =
    parse(new String(body, StandardCharsets.UTF_8)).toOption.map { json =>
      val c           = json.hcursor
      val description = c.get[Option[String]]("description").getOrElse(None)
      val topics      = c.get[Option[Seq[String]]]("topics").getOrElse(None).getOrElse(Nil)
      (description, topics)
    }
}

object RestGitHubClient {
  val DefaultApiUrl = "https://api.github.com"

  private val JsonMediaType = "application/vnd.github+json"
  private val RawMediaType  = "application/vnd.github.raw+json"
  private val ApiVersion    = "2022-11-28"
  private val UserAgent     = "starstorm-enricher"

  /** Waited past a reset, so the first call after it is not refused because of clock differences. */
  private val ResetMargin = Duration.ofSeconds(1)

  /** GitHub's advice for a secondary rate limit that gives no `retry-after`: wait at least a minute. */
  private val DefaultSecondaryWait = Duration.ofSeconds(60)

  /** From this many failures in a row for one request, the retries are logged as errors, not warnings. */
  private val ErrorAfterFailures = 5

  /** "owner/name" as its two parts. */
  def splitRepo(repo: String): (String, String) = repo.split('/') match {
    case Array(owner, name) if owner.nonEmpty && name.nonEmpty => (owner, name)
    case _ => throw new IllegalArgumentException(s"""repo "$repo" is not "owner/name"""")
  }

  /** GitHub's answer for a repo it blocked: `{"message": "Repository access blocked", "block": {"reason": ...}}`. */
  private[github] def isBlocked(body: Array[Byte]): Boolean =
    parse(new String(body, StandardCharsets.UTF_8)).toOption.exists { json =>
      val c = json.hcursor
      c.downField("block").focus.exists(_.isObject) ||
      c.get[String]("message").toOption.exists(_.trim.equalsIgnoreCase("Repository access blocked"))
    }

  /** One token (None: anonymous) and what GitHub last said about its rate limit. */
  private final class TokenSlot(position: Int, val token: Option[String]) {
    var remaining: Option[Int] = None
    var resetAt: Instant       = Instant.EPOCH
    var refused                = false

    def label: String = s"$position"

    /** No calls left before `resetAt`. */
    def usedUp(now: Instant): Boolean = remaining.contains(0) && now.isBefore(resetAt)

    def restUntil(until: Instant): Unit = {
      remaining = Some(0)
      if (until.isAfter(resetAt)) resetAt = until
    }

    def update(remainingHeader: Option[String], resetHeader: Option[String]): Unit = {
      remainingHeader.flatMap(s => scala.util.Try(s.trim.toInt).toOption).foreach(r => remaining = Some(r))
      resetHeader.flatMap(s => scala.util.Try(s.trim.toLong).toOption).foreach(s => resetAt = Instant.ofEpochSecond(s))
    }

    override def toString: String = s"TokenSlot($position)" // never the token itself
  }

  /** The exception's class and message, without the request (whose headers hold the token). */
  private def describe(e: Throwable): String = {
    val root = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toSeq.last
    s"${root.getClass.getSimpleName}${Option(root.getMessage).fold("")(m => s": $m")}"
  }

  private def snippet(body: Array[Byte]): String = {
    val s = new String(body, StandardCharsets.UTF_8).replaceAll("\\s+", " ")
    if (s.length > 200) s.take(200) + "…" else s
  }
}
