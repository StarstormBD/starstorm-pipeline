package starstorm.enricher.similar

import scala.collection.JavaConverters._

import com.mongodb.client.{MongoCollection, MongoDatabase}
import com.mongodb.client.model.{Filters, Projections}
import org.bson.Document
import org.bson.conversions.Bson
import org.slf4j.LoggerFactory

import starstorm.common.mongo.Collections

/** A searchable repo as search needs it: its stored embedding and what was embedded.
  *
  * @param textSource [[starstorm.common.model.TextSource]]: "readme" or "description"
  */
final case class Candidate(repo: String, embedding: Seq[Double], textSource: String)

/** What `repos` says about the repo a "similar repos" lookup starts from. */
sealed trait SourceRepo

object SourceRepo {

  /** The repo is searchable: it has an embedding. */
  final case class Searchable(candidate: Candidate) extends SourceRepo

  /** The repo is in `repos` but has no embedding (e.g. only Q1's counts, or fetched with no README and no description). */
  case object NotSearchable extends SourceRepo

  /** No such repo in `repos`. */
  case object Unknown extends SourceRepo
}

/** Where search gets its candidates from: the searchable repos that share at least one LSH band key with the
  * query (F12, ERD R12). [[MongoCandidateSource]] reads `repos`; tests use an in-memory one.
  */
trait CandidateSource {

  /** Every searchable repo with at least one of `bandKeys` in its `lshBands`, except `exclude`, each repo once.
    * Empty when there are none (or `bandKeys` is empty). In no particular order: [[SimilarRepos]] ranks them.
    */
  def candidates(bandKeys: Seq[String], exclude: Option[String]): Seq[Candidate]

  /** The repo a "similar repos" lookup starts from. */
  def source(repo: String): SourceRepo
}

/** [[CandidateSource]] on the `repos` collection. Read only.
  *
  * Candidates come from one query, `{lshBands: {$in: keys}, _id: {$ne: exclude}}`, answered with the `lshBands`
  * index ([[starstorm.enricher.MongoRepoStore.ensureIndexes]]); MongoDB returns each matching document once,
  * however many keys it shares. Only `embedding` and `textSource` are read. A document whose embedding or
  * text source is missing or unreadable is skipped with a warning: the enricher always writes the three
  * together, so that would be a damaged document, not a searchable repo.
  *
  * It gets the database from its caller, which owns the MongoClient, so it opens and closes nothing.
  */
final class MongoCandidateSource(database: MongoDatabase) extends CandidateSource {
  import MongoCandidateSource._

  private val log                              = LoggerFactory.getLogger(getClass)
  private val repos: MongoCollection[Document] = database.getCollection(Collections.Repos)

  override def candidates(bandKeys: Seq[String], exclude: Option[String]): Seq[Candidate] =
    if (bandKeys.isEmpty) Nil
    else {
      val docs = repos.find(candidateFilter(bandKeys, exclude)).projection(Fields).iterator()
      try {
        val seen = scala.collection.mutable.LinkedHashMap.empty[String, Candidate]
        docs.asScala.foreach { doc =>
          readCandidate(doc) match {
            case Some(c) => if (!seen.contains(c.repo)) seen(c.repo) = c
            case None    => log.warn(s"repos document ${doc.get("_id")} has band keys but no readable embedding and textSource; skipped")
          }
        }
        seen.values.toVector
      } finally docs.close()
    }

  override def source(repo: String): SourceRepo =
    Option(repos.find(Filters.eq("_id", repo)).projection(Fields).first()) match {
      case None => SourceRepo.Unknown
      case Some(doc) =>
        if (doc.get("embedding") == null) SourceRepo.NotSearchable
        else readCandidate(doc).fold[SourceRepo](SourceRepo.NotSearchable)(SourceRepo.Searchable)
    }

  /** MongoDB's query plan for a candidate lookup (`find(...).explain()`), e.g. to check it uses the index. */
  def explainCandidates(bandKeys: Seq[String], exclude: Option[String]): Document =
    repos.find(candidateFilter(bandKeys, exclude)).projection(Fields).explain()
}

object MongoCandidateSource {

  /** The fields search reads. */
  private val Fields: Bson = Projections.include("embedding", "textSource")

  /** `{lshBands: {$in: keys}}`, and `_id ≠ exclude` when given. */
  def candidateFilter(bandKeys: Seq[String], exclude: Option[String]): Bson = {
    val byBand = Filters.in("lshBands", bandKeys.distinct.asJava)
    exclude.fold(byBand)(repo => Filters.and(byBand, Filters.ne("_id", repo)))
  }

  /** A document's `_id`, `embedding` (any BSON numbers) and `textSource`, if all are there and readable. */
  private def readCandidate(doc: Document): Option[Candidate] =
    for {
      repo       <- Option(doc.get("_id")).collect { case s: String => s }
      textSource <- Option(doc.get("textSource")).collect { case s: String => s }
      embedding  <- Option(doc.get("embedding")).collect { case l: java.util.List[_] => l.asScala.toVector }
      numbers    <- Some(embedding.collect { case n: Number => n.doubleValue })
      if numbers.size == embedding.size && numbers.nonEmpty
    } yield Candidate(repo, numbers, textSource)
}
