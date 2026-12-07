package starstorm.enricher.github

/** What the GitHub API returns for a repo that exists (F6): the fields the enricher stores in `repos`.
  * Same names and meaning as in [[starstorm.common.model.RepoEnrichment]].
  *
  * @param readme      README text; None if the repo has no README
  * @param description repo description; None if empty
  * @param topics      GitHub topics; empty if none
  */
final case class GitHubRepo(readme: Option[String], description: Option[String], topics: Seq[String])
