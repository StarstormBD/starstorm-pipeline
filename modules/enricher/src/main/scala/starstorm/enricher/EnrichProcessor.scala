package starstorm.enricher

import java.time.Clock

import scala.util.control.NonFatal

import com.mongodb.MongoException
import org.apache.kafka.common.errors.{InterruptException, WakeupException}
import org.slf4j.LoggerFactory

import starstorm.common.enrich.EnrichedRepos
import starstorm.common.model.{EnrichReason, RepoToEnrich}
import starstorm.enricher.github.{GitHubClient, GitHubRejected, GitHubResult, NoUsableToken}

/** What happened to one `repos-to-enrich` message (for the log and the tests). */
sealed abstract class Outcome(val name: String)

object Outcome {
  case object DescriptionStored  extends Outcome("description_stored")  // description-only repo embedded
  case object DescriptionIgnored extends Outcome("description_ignored") // blank, or the repo is already enriched
  case object AlreadyEnriched    extends Outcome("already_enriched")    // fetched once before: no GitHub call
  case object Fetched            extends Outcome("fetched")
  case object NotFound           extends Outcome("not_found")
  case object Skipped            extends Outcome("skipped") // a message that can never succeed (logged)

  val All: Seq[Outcome] = Seq(DescriptionStored, DescriptionIgnored, AlreadyEnriched, Fetched, NotFound, Skipped)
}

/** Handles one `repos-to-enrich` message (F6, R6). Called by `EnricherMain` from one thread.
  *
  *  - `description_only`: the description in the message is embedded, with no GitHub call ([[RepoEnricher]]).
  *  - `attention` and `alert`: each repo is fetched from GitHub at most once. `enriched.mightContain` false means
  *    certainly not enriched; true is confirmed with `repos.enrichStatus` before skipping (a Bloom filter can
  *    wrongly say yes). A found repo is stored as `fetched`, a missing one as `not_found`; then it is added to `enriched`.
  *  - A README over 15 MiB ([[ReadmeTooLarge]]) is treated as missing: the description is embedded instead, if there
  *    is one. Never truncated.
  *
  * GitHub being down (network errors, 5xx) is not an error here: [[GitHubClient.fetch]] waits and retries until
  * GitHub answers, so such a message is never skipped.
  *
  * Errors: a message that can never succeed (unknown reason, malformed repo name, a request GitHub rejects with a
  * 4xx, the model failing on this text) is logged and skipped, so it can't block the queue. Errors that would hit
  * every message are thrown: MongoDB down, every GitHub token refused, and a stop (interruption, Kafka wakeup).
  * `EnricherMain` then stops without committing the message, so it is read again after the restart.
  *
  * @param clock `enrichedAt` is the time GitHub was called (contracts.md)
  */
final class EnrichProcessor(
    github: GitHubClient,
    enricher: RepoEnricher,
    enriched: EnrichedRepos,
    status: EnrichStatusLookup,
    clock: Clock = Clock.systemUTC()
) {
  private val log = LoggerFactory.getLogger(getClass)

  def process(request: RepoToEnrich): Outcome =
    try handle(request)
    catch {
      case e @ (_: MongoException | _: NoUsableToken | _: InterruptedException | _: WakeupException | _: InterruptException) =>
        throw e
      case e: GitHubRejected =>
        log.error(s"Skipped ${request.repo} (${request.reason}): ${e.getMessage}. Not stored; a later request tries again")
        Outcome.Skipped
      case NonFatal(e) =>
        log.error(s"Skipped ${request.repo} (${request.reason}): ${e.getClass.getSimpleName}: ${e.getMessage}", e)
        Outcome.Skipped
    }

  private def handle(request: RepoToEnrich): Outcome = request.reason match {
    case EnrichReason.DescriptionOnly =>
      if (enricher.enrichDescriptionOnly(request)) Outcome.DescriptionStored else Outcome.DescriptionIgnored
    case EnrichReason.Attention | EnrichReason.Alert =>
      fetchOnce(request.repo)
    case other =>
      log.warn(s"""Skipped ${request.repo}: unknown reason "$other" (expected one of ${EnrichReason.All.toSeq.sorted.mkString(", ")})""")
      Outcome.Skipped
  }

  private def fetchOnce(repo: String): Outcome =
    if (enriched.mightContain(repo) && status.isEnriched(repo)) Outcome.AlreadyEnriched
    else {
      val enrichedAt = clock.instant()
      val outcome = github.fetch(repo) match {
        case GitHubResult.Found(gh) =>
          try enricher.enrichFetched(repo, gh, enrichedAt)
          catch {
            case e: ReadmeTooLarge =>
              log.warn(s"$repo: README is ${e.bytes} bytes, over the ${e.limit}-byte limit; stored without it (description embedded if any)")
              enricher.enrichFetched(repo, gh.copy(readme = None), enrichedAt)
          }
          Outcome.Fetched
        case GitHubResult.NotFound =>
          enricher.markNotFound(repo, enrichedAt)
          Outcome.NotFound
      }
      enriched.add(repo) // only once its status is fetched or not_found
      outcome
    }
}
