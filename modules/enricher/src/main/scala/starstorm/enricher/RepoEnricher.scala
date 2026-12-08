package starstorm.enricher

import java.time.Instant

import starstorm.common.model.{EnrichReason, RepoToEnrich, TextSource}
import starstorm.enricher.embed.Embedder
import starstorm.enricher.github.GitHubRepo
import starstorm.enricher.lsh.LshIndex

/** Makes repos searchable (F12, R12): picks the text, embeds it, computes its LSH band keys and stores
  * them with the enricher's other fields.
  *
  *  - Description-only repo (CreateEvent with a description, no GitHub call): embeds the description.
  *    Ignored if the repo was already fetched or is not_found ([[RepoStore.storeDescriptionOnly]]).
  *  - Fetched repo: embeds the README; if there is none, the description; if neither, stores no
  *    embedding and keeps any existing one. A description-only repo switches to its README here.
  *  - Not-found repo: only the status changes; an existing description embedding is kept.
  *
  * Blank text counts as missing. The GitHub calls and the "already enriched?" check (F6) are the caller's.
  */
final class RepoEnricher(embedder: Embedder, lsh: LshIndex, store: RepoStore) {
  require(lsh.dim == Embedder.Dim, s"LSH index has dim ${lsh.dim}, but embeddings have ${Embedder.Dim} numbers")

  /** Handles a `description_only` request. Returns whether the repo was stored. */
  def enrichDescriptionOnly(request: RepoToEnrich): Boolean = {
    require(request.reason == EnrichReason.DescriptionOnly, s"not a description-only request: ${request.reason}")
    nonBlank(request.description) match {
      case Some(text) => store.storeDescriptionOnly(request.repo, text, Some(searchable(text, TextSource.Description)))
      case None       => false
    }
  }

  /** Stores what GitHub returned for an existing repo, fetched at `enrichedAt`.
    * Throws [[ReadmeTooLarge]] (nothing embedded or written) if the README is over [[RepoEnricher.MaxReadmeBytes]].
    */
  def enrichFetched(repo: String, github: GitHubRepo, enrichedAt: Instant): Unit = {
    github.readme.foreach(RepoEnricher.checkReadmeSize(repo, _))
    val cleaned = github.copy(readme = nonBlank(github.readme), description = nonBlank(github.description))
    val text = cleaned.readme
      .map(_ -> TextSource.Readme)
      .orElse(cleaned.description.map(_ -> TextSource.Description))
    store.storeFetched(repo, cleaned, enrichedAt, text.map { case (t, source) => searchable(t, source) })
  }

  /** Stores that GitHub no longer has the repo (checked at `enrichedAt`). */
  def markNotFound(repo: String, enrichedAt: Instant): Unit = store.storeNotFound(repo, enrichedAt)

  private def searchable(text: String, textSource: String): Searchable = {
    val embedding = Embedder.checked(embedder.embed(text))
    Searchable(embedding, textSource, lsh.bandKeys(embedding))
  }

  private def nonBlank(text: Option[String]): Option[String] = text.filter(_.trim.nonEmpty)
}

object RepoEnricher {

  /** Largest README stored, in UTF-8 bytes (BSON stores strings as UTF-8): 15 MiB. A `repos` document may
    * be at most 16 MiB; the remaining 1 MiB is far more than everything else in it needs (embedding about
    * 5 KB, band keys, description, topics and Q1's counters about 2 KB).
    */
  val MaxReadmeBytes: Long = 15L * 1024 * 1024

  /** Throws [[ReadmeTooLarge]] if `readme` is over [[MaxReadmeBytes]] in UTF-8. Never shortens it. */
  def checkReadmeSize(repo: String, readme: String): Unit = {
    // A Java char is at most 3 UTF-8 bytes, so short texts need no counting.
    if (readme.length.toLong * 3 > MaxReadmeBytes) {
      val bytes = utf8Length(readme)
      if (bytes > MaxReadmeBytes) throw new ReadmeTooLarge(repo, bytes, MaxReadmeBytes)
    }
  }

  /** UTF-8 size of `s` without copying it. */
  private[enricher] def utf8Length(s: String): Long = {
    var bytes = 0L
    var i     = 0
    while (i < s.length) {
      val c = s.charAt(i)
      if (c < 0x80) bytes += 1
      else if (c < 0x800) bytes += 2
      else if (Character.isHighSurrogate(c) && i + 1 < s.length && Character.isLowSurrogate(s.charAt(i + 1))) {
        bytes += 4; i += 1
      } else bytes += 3
      i += 1
    }
    bytes
  }
}

/** A README too large to store in a `repos` document. Nothing was embedded or written for the repo;
  * what to do instead (skip, or embed the description) is the caller's decision.
  */
final class ReadmeTooLarge(val repo: String, val bytes: Long, val limit: Long)
    extends IllegalArgumentException(s"README of $repo is $bytes bytes in UTF-8, over the $limit-byte limit")
