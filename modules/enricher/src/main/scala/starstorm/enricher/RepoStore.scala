package starstorm.enricher

import java.time.Instant
import java.util.Date

import scala.collection.JavaConverters._

import com.mongodb.{ErrorCategory, MongoWriteException}
import com.mongodb.client.{MongoCollection, MongoDatabase}
import com.mongodb.client.model.{Filters, Indexes, Projections, UpdateOptions}
import org.bson.Document
import org.bson.conversions.Bson

import starstorm.common.enrich.EnrichedRepos
import starstorm.common.model.EnrichStatus
import starstorm.common.mongo.Collections
import starstorm.enricher.github.GitHubRepo

/** The embedding of a repo's searchable text, with what was embedded and its LSH band keys.
  * Always written together, so `embedding`, `textSource` and `lshBands` can never disagree.
  *
  * @param textSource [[starstorm.common.model.TextSource]]
  */
final case class Searchable(embedding: Seq[Double], textSource: String, lshBands: Seq[String])

/** The enricher's writes to `repos`. Only the enricher's fields ([[starstorm.common.model.RepoEnrichment]])
  * are touched, so Q1's fields stay as they are (contracts.md, convention 10).
  * `topics` and `lshBands` are lists in the contract, so every write leaves them at least `[]`.
  */
trait RepoStore {

  /** Stores a description-only repo (from its CreateEvent, no GitHub call): status `pending`, the
    * description and, if given, its embedding. Does nothing if the repo was already fetched or is
    * `not_found`, so a late message never replaces data from GitHub. Returns whether it was stored.
    */
  def storeDescriptionOnly(repo: String, description: String, searchable: Option[Searchable]): Boolean

  /** Stores a fetched repo: status `fetched`, `enrichedAt`, topics, and the README and description when
    * present. With `searchable`, the embedding is replaced; without, any existing one is kept.
    */
  def storeFetched(repo: String, github: GitHubRepo, enrichedAt: Instant, searchable: Option[Searchable]): Unit

  /** Marks a repo `not_found`. Any existing description and embedding are kept. */
  def storeNotFound(repo: String, enrichedAt: Instant): Unit
}

/** Confirms the "already enriched?" check in `repos` (contracts.md, `EnrichedRepos`): a Bloom filter's "yes"
  * may be wrong, this answer is not.
  */
trait EnrichStatusLookup {

  /** Whether `repos` holds the repo as `fetched` or `not_found` (a `pending` description-only repo is not enriched). */
  def isEnriched(repo: String): Boolean
}

/** [[RepoStore]] on MongoDB: one `updateOne` with upsert per write, never a replace.
  *
  * Updates are pipelines with one `$set` stage, so a list field can be set to `[]` only when it is
  * missing (`$ifNull`), without overwriting a value already there. Every value from outside (README,
  * description, topics, embedding) is wrapped in `$literal`, so text such as "$HOME" is stored as is
  * instead of being read as a field path.
  *
  * It gets the database from `EnricherMain`, which owns the MongoClient, so it opens and closes nothing.
  */
final class MongoRepoStore(database: MongoDatabase) extends RepoStore with EnrichStatusLookup {
  import MongoRepoStore._

  private val repos: MongoCollection[Document] = database.getCollection(Collections.Repos)
  private val upsert                           = new UpdateOptions().upsert(true)

  /** Creates the `lshBands` index (one entry per band key) that search looks candidates up with. Idempotent. */
  def ensureIndexes(): Unit = {
    repos.createIndex(Indexes.ascending("lshBands"))
    ()
  }

  /** Reads only `_id`, through the `_id` index. Uses the same filter as `EnrichedRepos.load`. */
  override def isEnriched(repo: String): Boolean =
    repos.find(Filters.and(Filters.eq("_id", repo), EnrichedRepos.Enriched)).projection(Projections.include("_id")).first() != null

  override def storeDescriptionOnly(repo: String, description: String, searchable: Option[Searchable]): Boolean = {
    val set = new Document("enrichStatus", EnrichStatus.Pending)
      .append("description", literal(description))
      .append("topics", keepOrEmpty("topics"))
    appendSearchableOrKeep(set, searchable)
    // Matches a repo not yet fetched (no document, no status, or pending). For a fetched or not_found
    // repo nothing matches and the upsert's insert is refused with a duplicate key, so check and write
    // are one atomic step. See upsertOrRetry for the case where the duplicate is a concurrent insert.
    val notFetched = Filters.and(
      Filters.eq("_id", repo),
      Filters.nin("enrichStatus", EnrichStatus.Fetched, EnrichStatus.NotFound)
    )
    upsertOrRetry(notFetched, set)
  }

  override def storeFetched(repo: String, github: GitHubRepo, enrichedAt: Instant, searchable: Option[Searchable]): Unit = {
    val set = new Document("enrichStatus", EnrichStatus.Fetched)
      .append("enrichedAt", literal(Date.from(enrichedAt)))
      .append("topics", literal(github.topics.asJava))
    github.readme.foreach(r => set.append("readme", literal(r)))
    github.description.foreach(d => set.append("description", literal(d)))
    appendSearchableOrKeep(set, searchable)
    upsertOrRetry(Filters.eq("_id", repo), set)
    ()
  }

  override def storeNotFound(repo: String, enrichedAt: Instant): Unit = {
    val set = new Document("enrichStatus", EnrichStatus.NotFound)
      .append("enrichedAt", literal(Date.from(enrichedAt)))
      .append("topics", keepOrEmpty("topics"))
      .append("lshBands", keepOrEmpty("lshBands"))
    upsertOrRetry(Filters.eq("_id", repo), set)
    ()
  }

  /** Runs the `$set` stage as an upsert. If the insert hits a duplicate key (the document did not match
    * the filter, but a document with this `_id` exists, e.g. Q1 inserted it at the same moment, or it is
    * already fetched), updates once more without upsert. Returns whether a document was written.
    * Any other MongoDB error is thrown.
    */
  private def upsertOrRetry(filter: Bson, set: Document): Boolean = {
    val pipeline = java.util.Collections.singletonList(new Document("$set", set))
    retryOnDuplicateKey(
      () => { repos.updateOne(filter, pipeline, upsert); () },
      () => repos.updateOne(filter, pipeline).getMatchedCount > 0
    )
  }
}

object MongoRepoStore {

  /** Runs `upsertOnce`; true if it succeeds. On a duplicate-key error only, returns `updateExisting()`:
    * whether the now-existing document matched. Any other error is thrown.
    */
  def retryOnDuplicateKey(upsertOnce: () => Unit, updateExisting: () => Boolean): Boolean =
    try {
      upsertOnce()
      true
    } catch {
      case e: MongoWriteException if e.getError.getCategory == ErrorCategory.DUPLICATE_KEY => updateExisting()
    }

  private def literal(value: AnyRef): Document = new Document("$literal", value)

  /** The field's current value, or `[]` if it is missing. */
  private def keepOrEmpty(field: String): Document =
    new Document("$ifNull", java.util.Arrays.asList(s"$$$field", java.util.Collections.emptyList()))

  /** With `searchable`: its three fields. Without: the existing embedding is kept, and `lshBands` is set
    * to `[]` only if missing (so a repo without an embedding has no band keys, and one with keeps its own).
    */
  private def appendSearchableOrKeep(set: Document, searchable: Option[Searchable]): Unit =
    searchable match {
      case Some(s) =>
        set
          .append("embedding", literal(s.embedding.map(Double.box).asJava))
          .append("textSource", literal(s.textSource))
          .append("lshBands", literal(s.lshBands.asJava))
      case None =>
        set.append("lshBands", keepOrEmpty("lshBands"))
    }
}
