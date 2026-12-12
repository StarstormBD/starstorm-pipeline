package starstorm.enricher.similar

/** Test-only [[CandidateSource]]: repos kept in memory, each with its band keys. Behaves like
  * [[MongoCandidateSource]] (any shared key, each repo once, `exclude` left out), unless `excludes` or
  * `dedupes` is turned off to check that [[SimilarRepos]] doesn't rely on it.
  */
final class InMemoryCandidateSource(excludes: Boolean = true, dedupes: Boolean = true) extends CandidateSource {
  import InMemoryCandidateSource.Entry

  private var entries = Vector.empty[(String, Entry)]

  /** Band key lists asked for, in order. */
  var asked: Vector[Seq[String]] = Vector.empty

  /** A searchable repo with these band keys. */
  def add(repo: String, embedding: Seq[Double], textSource: String, bands: Seq[String]): this.type = {
    entries :+= repo -> Entry(Some(Candidate(repo, embedding, textSource)), bands)
    this
  }

  /** A repo in `repos` without an embedding. */
  def addNotSearchable(repo: String): this.type = {
    entries :+= repo -> Entry(None, Nil)
    this
  }

  override def candidates(bandKeys: Seq[String], exclude: Option[String]): Seq[Candidate] = {
    asked :+= bandKeys
    val keys = bandKeys.toSet
    val hits = entries.collect {
      case (repo, Entry(Some(c), bands)) if bands.exists(keys) && !(excludes && exclude.contains(repo)) => c
    }
    if (dedupes) hits.groupBy(_.repo).values.map(_.head).toVector else hits
  }

  override def source(repo: String): SourceRepo =
    entries.find(_._1 == repo).map(_._2) match {
      case None                    => SourceRepo.Unknown
      case Some(Entry(None, _))    => SourceRepo.NotSearchable
      case Some(Entry(Some(c), _)) => SourceRepo.Searchable(c)
    }
}

object InMemoryCandidateSource {
  private final case class Entry(candidate: Option[Candidate], bands: Seq[String])
}
