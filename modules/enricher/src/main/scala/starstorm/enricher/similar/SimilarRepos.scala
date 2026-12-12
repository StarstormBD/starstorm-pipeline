package starstorm.enricher.similar

import org.slf4j.LoggerFactory

import starstorm.common.lsh.LshIndex
import starstorm.common.model.TextSource
import starstorm.enricher.embed.Embedder

/** One result: a searchable repo and its exact cosine similarity to the query or source repo.
  *
  * @param textSource [[TextSource]]: what the repo's embedding was made from
  */
final case class SimilarRepo(repo: String, score: Double, textSource: String) {

  /** "README" or "description only" (US6 scenario 1). */
  def label: String = SimilarRepos.label(textSource)
}

/** The answer to "repos similar to this one" (US6 scenario 3). */
sealed trait SimilarLookup

object SimilarLookup {

  /** The repo is searchable; up to [[SimilarRepos.k]] similar repos, best first, never the repo itself. May be empty. */
  final case class Found(results: Seq[SimilarRepo]) extends SimilarLookup

  /** The repo is in `repos` but has no embedding, so there is nothing to compare with. */
  case object NotSearchable extends SimilarLookup

  /** No such repo in `repos`. */
  case object UnknownRepo extends SimilarLookup
}

/** Semantic search and similar repos (F12; FR-014, US6, ERD R12).
  *
  * Both lookups run the same two steps:
  *  1. '''Candidates''' (approximate): the band keys of the query embedding, computed with the stored
  *     `lsh_config` hyperplanes ([[LshIndex]]), and every searchable repo sharing at least one of them
  *     ([[CandidateSource]], an indexed lookup on `repos.lshBands`).
  *  2. '''Exact re-ranking''': the cosine similarity of the query embedding with each candidate's stored
  *     embedding; the best [[k]], highest score first, equal scores by repo name (A to Z).
  *
  * No minimum score: whatever shares a band key is ranked. Results are empty only when no repo shares a
  * band key with the query (US6 scenario 2). For a similar-repos lookup the source repo is never a result.
  *
  * The future Python API must give the same results: same stored hyperplanes and band keys (contracts.md
  * `lsh_config`), the query embedded the same way (all-MiniLM-L6-v2, 256 tokens, mean pooling, L2 norm),
  * cosine over the stored embeddings, the same k and tie rule.
  *
  * @param index      the stored LSH index ([[starstorm.enricher.lsh.LshConfigStore.load]]), never a new one
  * @param candidates where candidates come from
  * @param k          most results returned (10, FR-014)
  */
final class SimilarRepos(index: LshIndex, candidates: CandidateSource, val k: Int = SimilarRepos.DefaultK) {
  require(k > 0, s"k must be > 0, was $k")

  private val log = LoggerFactory.getLogger(getClass)

  /** Up to [[k]] repos similar to `repo`, by its stored embedding. */
  def similarTo(repo: String): SimilarLookup =
    candidates.source(repo) match {
      case SourceRepo.Unknown       => SimilarLookup.UnknownRepo
      case SourceRepo.NotSearchable => SimilarLookup.NotSearchable
      case SourceRepo.Searchable(c) =>
        if (c.embedding.length != index.dim) {
          log.warn(s"$repo has an embedding of ${c.embedding.length} numbers, expected ${index.dim}; treated as not searchable")
          SimilarLookup.NotSearchable
        } else if (!SimilarRepos.allFinite(c.embedding)) {
          log.warn(s"$repo has an embedding with NaN or infinite numbers; treated as not searchable")
          SimilarLookup.NotSearchable
        } else SimilarLookup.Found(rank(c.embedding, exclude = Some(repo)))
    }

  /** Up to [[k]] repos matching a free-text query (US6 scenario 1). The query is embedded with `embedder`,
    * which must be the model the stored embeddings came from.
    */
  def search(query: String, embedder: Embedder): Seq[SimilarRepo] = {
    require(query != null && query.trim.nonEmpty, "the search query is empty")
    searchEmbedding(Embedder.checked(embedder.embed(query.trim)))
  }

  /** Up to [[k]] repos for an already embedded query. */
  def searchEmbedding(embedding: Seq[Double]): Seq[SimilarRepo] = {
    require(embedding.length == index.dim, s"query embedding has ${embedding.length} numbers, expected ${index.dim}")
    require(SimilarRepos.allFinite(embedding), "query embedding contains NaN or infinite numbers")
    rank(embedding, exclude = None)
  }

  /** Steps 1 and 2: candidates by band key, then exact cosine, top [[k]]. */
  private def rank(query: Seq[Double], exclude: Option[String]): Seq[SimilarRepo] = {
    val keys  = index.bandKeys(query)
    val found = candidates.candidates(keys, exclude)
    val q     = query.toArray
    val scored = found.iterator
      .filterNot(c => exclude.contains(c.repo)) // also when a source does not exclude it itself
      .filter { c =>
        val ok = c.embedding.length == q.length
        if (!ok) log.warn(s"${c.repo} has an embedding of ${c.embedding.length} numbers, expected ${q.length}; skipped")
        ok
      }
      .filter { c =>
        val ok = c.embedding.exists(_ != 0.0)
        if (!ok) log.warn(s"${c.repo} has an all-zero embedding (no direction to compare); skipped")
        ok
      }
      .map(c => SimilarRepo(c.repo, SimilarRepos.cosine(q, c.embedding.toArray), c.textSource))
      .filter { r =>
        val ok = !r.score.isNaN && !r.score.isInfinite
        if (!ok) log.warn(s"${r.repo} has an embedding with NaN or infinite numbers; skipped")
        ok
      }
      .map(r => r.repo -> r)
      .toMap // each repo once, should a source return one twice
      .values
      .toSeq
    SimilarRepos.top(scored, k)
  }
}

object SimilarRepos {

  /** FR-014: the top 10. */
  val DefaultK = 10

  val ReadmeLabel          = "README"
  val DescriptionOnlyLabel = "description only"

  /** The label shown for a [[TextSource]] value; an unexpected value is shown as stored. */
  def label(textSource: String): String = textSource match {
    case TextSource.Readme      => ReadmeLabel
    case TextSource.Description => DescriptionOnlyLabel
    case other                  => other
  }

  /** True when no number is NaN or infinite. */
  def allFinite(v: Seq[Double]): Boolean = v.forall(x => !x.isNaN && !x.isInfinite)

  /** Best first: highest score, then repo name A to Z for equal scores; at most `k`. */
  def top(results: Seq[SimilarRepo], k: Int): Seq[SimilarRepo] =
    results.sortBy(r => (-r.score, r.repo)).take(k)

  /** Cosine similarity, `dot(a, b) / (|a| |b|)`; 0 when either vector is all zeros. Stored embeddings have
    * length 1, so this equals their dot product, but dividing keeps it exact for any vector.
    */
  def cosine(a: Array[Double], b: Array[Double]): Double = {
    require(a.length == b.length, s"vectors of different sizes: ${a.length} and ${b.length}")
    var dot, na, nb = 0.0
    var i           = 0
    while (i < a.length) {
      dot += a(i) * b(i)
      na += a(i) * a(i)
      nb += b(i) * b(i)
      i += 1
    }
    if (na == 0.0 || nb == 0.0) 0.0 else dot / (math.sqrt(na) * math.sqrt(nb))
  }
}
