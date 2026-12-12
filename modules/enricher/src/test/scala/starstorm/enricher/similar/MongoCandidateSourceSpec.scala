package starstorm.enricher.similar

import java.time.Instant

import scala.collection.JavaConverters._

import org.bson.Document

import starstorm.common.lsh.LshIndex
import starstorm.common.model.TextSource
import starstorm.common.mongo.Collections
import starstorm.enricher.{MongoRepoStore, MongoTestSupport, Searchable}
import starstorm.enricher.github.GitHubRepo
import starstorm.enricher.lsh.LshConfigStore

/** [[MongoCandidateSource]] and [[SimilarRepos]] against a real MongoDB (skipped without one). Documents are
  * written with the enricher's own [[MongoRepoStore]], so they have the production shape.
  */
class MongoCandidateSourceSpec extends MongoTestSupport {

  private val now   = Instant.parse("2025-03-12T15:00:00Z")
  private val index = LshIndex.create(seed = 20261207L)

  /** A unit vector of 384 numbers, mostly along axis `axis`, a little along `axis + 1`. */
  private def vec(axis: Int, tilt: Double = 0.0): Seq[Double] = {
    val v    = Array.fill(index.dim)(0.0)
    v(axis) = 1.0
    v(axis + 1) = tilt
    val norm = math.sqrt(1.0 + tilt * tilt)
    v.toSeq.map(_ / norm)
  }

  private def store(): MongoRepoStore = { val s = new MongoRepoStore(db); s.ensureIndexes(); s }

  private def readme(store: MongoRepoStore, repo: String, v: Seq[Double], bands: Seq[String]): Unit =
    store.storeFetched(repo, GitHubRepo(Some(s"# $repo"), Some("d"), Nil), now, Some(Searchable(v, TextSource.Readme, bands)))

  private def description(store: MongoRepoStore, repo: String, v: Seq[Double], bands: Seq[String]): Unit =
    assert(store.storeDescriptionOnly(repo, s"about $repo", Some(Searchable(v, TextSource.Description, bands))))

  private def repos = db.getCollection(Collections.Repos)

  test("candidates: every repo sharing at least one band key, each once, without the excluded one") {
    needsMongo()
    val s = store()
    readme(s, "o/all", vec(0), Seq("0-1", "1-1", "2-1"))
    description(s, "o/one", vec(0, 0.2), Seq("0-1", "1-0", "2-0"))
    readme(s, "o/none", vec(0), Seq("0-0", "1-0", "2-0"))
    readme(s, "o/me", vec(0), Seq("0-1", "1-1", "2-1"))
    val source = new MongoCandidateSource(db)

    val found = source.candidates(Seq("0-1", "1-1", "2-1"), exclude = Some("o/me"))
    assertEquals(found.map(_.repo).sorted, Seq("o/all", "o/one")) // o/all shares 3 keys, listed once
    val one = found.find(_.repo == "o/one").get
    assertEquals(one.textSource, TextSource.Description)
    assertEquals(one.embedding.size, 384)
    one.embedding.zip(vec(0, 0.2)).foreach { case (a, b) => assertEqualsDouble(a, b, 1e-12) }

    assertEquals(source.candidates(Seq("0-1"), exclude = None).map(_.repo).sorted, Seq("o/all", "o/me", "o/one"))
    assertEquals(source.candidates(Seq("9-1"), exclude = None), Nil)
    assertEquals(source.candidates(Nil, exclude = None), Nil)
  }

  test("candidates skip a damaged document whose embedding or text source is missing or unreadable") {
    needsMongo()
    val s = store()
    readme(s, "o/ok", vec(0), Seq("0-1"))
    repos.insertOne(new Document("_id", "o/no-embedding").append("lshBands", List("0-1").asJava).append("textSource", "readme"))
    repos.insertOne(
      new Document("_id", "o/text-embedding")
        .append("lshBands", List("0-1").asJava)
        .append("textSource", "readme")
        .append("embedding", List[AnyRef]("x", Double.box(1.0)).asJava)
    )
    repos.insertOne(
      new Document("_id", "o/no-source").append("lshBands", List("0-1").asJava).append("embedding", List(Double.box(1.0)).asJava)
    )
    assertEquals(new MongoCandidateSource(db).candidates(Seq("0-1"), None).map(_.repo), Seq("o/ok"))
  }

  test("source: searchable, in repos without an embedding, or unknown") {
    needsMongo()
    val s = store()
    readme(s, "o/searchable", vec(3), Seq("0-1"))
    s.storeNotFound("o/gone-before-fetch", now) // no embedding
    s.storeFetched("o/empty", GitHubRepo(None, None, Nil), now, None) // fetched, nothing to embed
    val source = new MongoCandidateSource(db)
    source.source("o/searchable") match {
      case SourceRepo.Searchable(c) =>
        assertEquals(c.repo, "o/searchable")
        assertEquals(c.textSource, TextSource.Readme)
      case other => fail(s"expected Searchable, got $other")
    }
    assertEquals(source.source("o/gone-before-fetch"), SourceRepo.NotSearchable)
    assertEquals(source.source("o/empty"), SourceRepo.NotSearchable)
    assertEquals(source.source("o/missing"), SourceRepo.Unknown)
  }

  test("explain: the candidate lookup uses the lshBands index, not a collection scan") {
    needsMongo()
    val s = store()
    (0 until 50).foreach(i => readme(s, s"o/r$i", vec(i % 10), Seq(s"0-$i", s"1-${i % 5}")))
    val plan = new MongoCandidateSource(db).explainCandidates(Seq("0-7", "1-3"), exclude = Some("o/r7"))
    val winning = Option(plan.get("queryPlanner", classOf[Document]))
      .map(_.get("winningPlan", classOf[Document]))
      .getOrElse(fail(s"no queryPlanner.winningPlan in ${plan.toJson}"))
      .toJson
    assert(winning.contains("IXSCAN"), s"no index scan in $winning")
    assert(winning.contains("lshBands_1"), s"not the lshBands index in $winning")
    assert(!winning.contains("COLLSCAN"), s"collection scan in $winning")
  }

  test("end to end: similar repos and search over MongoDB with the stored lsh_config") {
    needsMongo()
    val lsh = new LshConfigStore(db).loadOrCreate(seed = 20261207L, now = now) // as the enricher does
    val s   = store()
    val all = Seq(
      ("o/me", vec(0), TextSource.Readme),
      ("o/near", vec(0, 0.1), TextSource.Description),
      ("o/close", vec(0, 0.3), TextSource.Readme),
      ("o/far", vec(200), TextSource.Readme)
    )
    all.foreach {
      case (repo, v, TextSource.Readme) => readme(s, repo, v, lsh.bandKeys(v))
      case (repo, v, _)                 => description(s, repo, v, lsh.bandKeys(v))
    }
    s.storeNotFound("o/counted", now)

    val similar = new SimilarRepos(new LshConfigStore(db).load(), new MongoCandidateSource(db))
    val SimilarLookup.Found(results) = similar.similarTo("o/me")
    assertEquals(results.map(_.repo).take(2), Seq("o/near", "o/close"))
    assert(!results.exists(_.repo == "o/me"))
    assertEquals(results.take(2).map(_.label), Seq("description only", "README"))
    assert(results.forall(_.score <= 1.0 + 1e-9))

    assertEquals(similar.searchEmbedding(vec(0)).head.repo, "o/me")
    assertEquals(similar.similarTo("o/counted"), SimilarLookup.NotSearchable)
    assertEquals(similar.similarTo("o/missing"), SimilarLookup.UnknownRepo)
  }
}
