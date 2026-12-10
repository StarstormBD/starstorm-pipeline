package starstorm.enricher.github

/** Reads one repo from GitHub (F6, ERD §6.4). The enricher depends only on this trait;
  * [[RestGitHubClient]] is the real one, tests use fakes.
  */
trait GitHubClient {

  /** The repo's README, description and topics, or [[GitHubResult.NotFound]] when the repo no longer exists
    * under this name (deleted, renamed or blocked). Waits through rate limits and GitHub outages instead of
    * failing, so a request is never given up because GitHub was down.
    *
    * @param repo "owner/name"
    * @throws GitHubRejected when GitHub refuses the request itself (a 4xx that no retry can change)
    */
  def fetch(repo: String): GitHubResult
}

/** What [[GitHubClient.fetch]] found. A sealed trait is fine here: it never goes to Kafka, MongoDB or Spark. */
sealed trait GitHubResult

object GitHubResult {

  /** The repo exists. `readme` is None when it has no README. */
  final case class Found(repo: GitHubRepo) extends GitHubResult

  /** Deleted, renamed (GitHub answers the old name with a redirect, which is not followed) or blocked. */
  case object NotFound extends GitHubResult
}

/** GitHub refused the request for one repo with a 4xx that is not "not found", a rate limit or a bad token
  * (e.g. 400, 422). The same request would be refused again, so it is not retried. Nothing was stored.
  */
final class GitHubRejected(val repo: String, val status: Int, detail: String)
    extends RuntimeException(s"GitHub rejected the request for $repo: HTTP $status: $detail")

/** A token GitHub refused (401). Every token was refused, so the enricher can never fetch. */
final class NoUsableToken(message: String) extends IllegalStateException(message)
