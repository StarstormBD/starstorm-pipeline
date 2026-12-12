package starstorm.enricher.similar

import starstorm.common.lsh.LshIndex
import starstorm.common.model.TextSource
import starstorm.enricher.embed.{Embedder, FakeEmbedder}

/** Candidate retrieval and exact ranking, with an in-memory candidate source (no MongoDB, no model). */
class SimilarReposSpec extends munit.FunSuite {

  // A small index: 3-d vectors, 4 bands of 2 bits.
  private val index = LshIndex.create(seed = 1L, dim = 3, bands = 4, rowsPerBand = 2)
  private val query = Seq(1.0, 0.0, 0.0)
  private val keys  = index.bandKeys(query)

  private def cos(a: Seq[Double], b: Seq[Double]) = SimilarRepos.cosine(a.toArray, b.toArray)

  private def source(): InMemoryCandidateSource = new InMemoryCandidateSource()

  test("candidates are asked for with the query's band keys from the stored index") {
    val src = source()
    new SimilarRepos(index, src).searchEmbedding(query)
    assertEquals(src.asked, Vector(keys))
  }

  test("results are ranked by exact cosine over the stored embeddings, best first") {
    val a = Seq(0.9, 0.1, 0.0)
    val b = Seq(0.5, 0.5, 0.0)
    val c = Seq(0.1, 0.9, 0.3)
    val src = source()
      .add("o/b", b, TextSource.Readme, keys)
      .add("o/c", c, TextSource.Readme, keys)
      .add("o/a", a, TextSource.Readme, keys)
    val results = new SimilarRepos(index, src).searchEmbedding(query)
    assertEquals(results.map(_.repo), Seq("o/a", "o/b", "o/c"))
    assertEqualsDouble(results.head.score, cos(query, a), 1e-12)
    assertEqualsDouble(results(1).score, 0.5 / math.sqrt(0.5), 1e-12) // not normalized: still the true cosine
  }

  test("only repos sharing at least one band key are candidates, however similar the others are") {
    val src = source()
      .add("o/one-key", Seq(0.2, 0.9, 0.0), TextSource.Readme, Seq(keys.head, "x-99"))
      .add("o/no-key", query, TextSource.Readme, Seq("x-1", "x-2")) // identical vector, but no shared key
    assertEquals(new SimilarRepos(index, src).searchEmbedding(query).map(_.repo), Seq("o/one-key"))
  }

  test("at most 10 results: the 10 best of 15 candidates") {
    val src = source()
    (1 to 15).foreach(i => src.add(f"o/r$i%02d", Seq(1.0, i.toDouble / 10, 0.0), TextSource.Readme, keys))
    val results = new SimilarRepos(index, src).searchEmbedding(query)
    assertEquals(results.size, 10)
    assertEquals(results.map(_.repo), (1 to 10).map(i => f"o/r$i%02d")) // smaller y = closer to the query
    assertEquals(SimilarRepos.DefaultK, 10)
  }

  test("a custom k, and k must be positive") {
    val src = source()
    (1 to 5).foreach(i => src.add(s"o/r$i", Seq(1.0, i.toDouble, 0.0), TextSource.Readme, keys))
    assertEquals(new SimilarRepos(index, src, k = 3).searchEmbedding(query).size, 3)
    intercept[IllegalArgumentException](new SimilarRepos(index, src, k = 0))
  }

  test("equal scores are ordered by repo name, whatever order the source returns them in") {
    val same = Seq(1.0, 1.0, 0.0)
    val src = source()
      .add("zeta/x", same, TextSource.Readme, keys)
      .add("alpha/x", same, TextSource.Readme, keys)
      .add("mid/x", same, TextSource.Readme, keys)
      .add("best/x", query, TextSource.Readme, keys)
    val results = new SimilarRepos(index, src).searchEmbedding(query)
    assertEquals(results.map(_.repo), Seq("best/x", "alpha/x", "mid/x", "zeta/x"))
    assertEquals(SimilarRepos.top(results.reverse, 10), results)
  }

  test("labels: README, description only, and an unexpected text source shown as stored") {
    val src = source()
      .add("o/readme", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
      .add("o/desc", Seq(1.0, 0.2, 0.0), TextSource.Description, keys)
      .add("o/odd", Seq(1.0, 0.3, 0.0), "other", keys)
    val byRepo = new SimilarRepos(index, src).searchEmbedding(query).map(r => r.repo -> r.label).toMap
    assertEquals(byRepo, Map("o/readme" -> "README", "o/desc" -> "description only", "o/odd" -> "other"))
    assertEquals(SimilarRepo("o/x", 0.5, TextSource.Description).textSource, "description")
  }

  test("no candidates: an empty list, for a search and for a similar-repos lookup") {
    val src = source()
      .add("o/far", query, TextSource.Readme, Seq("x-1"))
      .add("o/me", query, TextSource.Readme, Seq("x-2"))
    val similar = new SimilarRepos(index, src)
    assertEquals(similar.searchEmbedding(query), Nil)
    assertEquals(similar.similarTo("o/me"), SimilarLookup.Found(Nil))
    assertEquals(new SimilarRepos(index, source()).searchEmbedding(query), Nil) // nothing searchable at all
  }

  test("similarTo: the repo's own stored embedding is the query, and the repo itself is never a result") {
    val me    = Seq(0.8, 0.2, 0.1)
    val other = Seq(0.7, 0.3, 0.0)
    val myKeys = index.bandKeys(me)
    // excludes = false: the source returns the repo itself; SimilarRepos must still drop it
    val src = new InMemoryCandidateSource(excludes = false)
      .add("o/me", me, TextSource.Readme, myKeys)
      .add("o/other", other, TextSource.Description, myKeys)
    val SimilarLookup.Found(results) = new SimilarRepos(index, src).similarTo("o/me")
    assertEquals(results.map(_.repo), Seq("o/other"))
    assertEqualsDouble(results.head.score, cos(me, other), 1e-12)
    assertEquals(src.asked, Vector(myKeys))
  }

  test("similarTo and search share the same retrieval and ranking") {
    val me  = Seq(0.8, 0.2, 0.1)
    val src = source().add("o/me", me, TextSource.Readme, index.bandKeys(me))
    (1 to 12).foreach(i => src.add(s"o/r$i", Seq(1.0, i.toDouble / 7, (i % 3).toDouble / 5), TextSource.Readme, index.bandKeys(me).take(1)))
    val similar                      = new SimilarRepos(index, src)
    val SimilarLookup.Found(results) = similar.similarTo("o/me")
    val bySearch = new SimilarRepos(index, src, k = 11).searchEmbedding(me).filterNot(_.repo == "o/me").take(10)
    assertEquals(results, bySearch)
  }

  test("a repo the source returns twice is listed once") {
    val src = new InMemoryCandidateSource(dedupes = false)
      .add("o/twice", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
      .add("o/twice", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
      .add("o/once", Seq(1.0, 0.2, 0.0), TextSource.Readme, keys)
    assertEquals(src.candidates(keys, None).size, 3)
    assertEquals(new SimilarRepos(index, src).searchEmbedding(query).map(_.repo), Seq("o/twice", "o/once"))
  }

  test("unknown repo and repo without an embedding") {
    val src     = source().addNotSearchable("o/counted-only")
    val similar = new SimilarRepos(index, src)
    assertEquals(similar.similarTo("o/missing"), SimilarLookup.UnknownRepo)
    assertEquals(similar.similarTo("o/counted-only"), SimilarLookup.NotSearchable)
    assertEquals(src.asked, Vector.empty) // no candidate lookup for either
  }

  test("a source repo or a candidate with a broken embedding is never ranked") {
    val src = source()
      .add("o/short-me", Seq(1.0, 0.0), TextSource.Readme, keys)
      .add("o/short", Seq(1.0, 0.0), TextSource.Readme, keys)
      .add("o/nan", Seq(Double.NaN, 0.0, 0.0), TextSource.Readme, keys)
      .add("o/ok", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
    val similar = new SimilarRepos(index, src)
    assertEquals(similar.searchEmbedding(query).map(_.repo), Seq("o/ok"))
    assertEquals(similar.similarTo("o/short-me"), SimilarLookup.NotSearchable)
    intercept[IllegalArgumentException](similar.searchEmbedding(Seq(1.0, 0.0)))
  }

  test("an all-zero candidate embedding is skipped, not ranked with score 0") {
    val src = source()
      .add("o/zero", Seq(0.0, 0.0, 0.0), TextSource.Readme, keys)
      .add("o/orthogonal", Seq(0.0, 1.0, 0.0), TextSource.Readme, keys) // a real cosine of 0: still ranked
      .add("o/ok", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
    val results = new SimilarRepos(index, src).searchEmbedding(query)
    assertEquals(results.map(_.repo), Seq("o/ok", "o/orthogonal"))
    assertEquals(results.last.score, 0.0)
  }

  test("an infinite candidate embedding is skipped") {
    val src = source()
      .add("o/inf", Seq(Double.PositiveInfinity, 0.0, 0.0), TextSource.Readme, keys)
      .add("o/neg-inf", Seq(1.0, Double.NegativeInfinity, 0.0), TextSource.Readme, keys)
      .add("o/ok", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
    assertEquals(new SimilarRepos(index, src).searchEmbedding(query).map(_.repo), Seq("o/ok"))
  }

  test("similarTo: a source embedding of the right size with NaN or infinite numbers is not searchable") {
    val src = source()
      .add("o/nan-me", Seq(Double.NaN, 0.0, 0.0), TextSource.Readme, keys)
      .add("o/inf-me", Seq(1.0, Double.PositiveInfinity, 0.0), TextSource.Readme, keys)
      .add("o/ok", Seq(1.0, 0.1, 0.0), TextSource.Readme, keys)
    val similar = new SimilarRepos(index, src)
    assertEquals(similar.similarTo("o/nan-me"), SimilarLookup.NotSearchable)
    assertEquals(similar.similarTo("o/inf-me"), SimilarLookup.NotSearchable)
    assertEquals(src.asked, Vector.empty) // no candidate lookup with a broken query
  }

  test("searchEmbedding refuses a query with NaN or infinite numbers") {
    val similar = new SimilarRepos(index, source().add("o/ok", query, TextSource.Readme, keys))
    Seq(Seq(Double.NaN, 0.0, 0.0), Seq(1.0, Double.PositiveInfinity, 0.0), Seq(0.0, 0.0, Double.NegativeInfinity)).foreach { bad =>
      val e = intercept[IllegalArgumentException](similar.searchEmbedding(bad))
      assert(e.getMessage.contains("NaN or infinite"), e.getMessage)
    }
    assert(SimilarRepos.allFinite(query))
  }

  test("search embeds the trimmed query text and ranks like searchEmbedding; an empty query is refused") {
    val index384 = LshIndex.create(seed = 3L)
    val embedder = new FakeEmbedder
    val target   = embedder.embed("vector database in rust")
    val other    = embedder.embed("something else")
    val src = source()
      .add("o/target", target, TextSource.Readme, index384.bandKeys(target))
      .add("o/other", other, TextSource.Description, index384.bandKeys(target).take(1))
    embedder.calls = Vector.empty
    val results = new SimilarRepos(index384, src).search("  vector database in rust ", embedder)
    assertEquals(embedder.calls, Vector("vector database in rust"))
    assertEquals(results.map(_.repo), Seq("o/target", "o/other"))
    assertEqualsDouble(results.head.score, 1.0, 1e-9)
    assertEquals(results.map(_.label), Seq("README", "description only"))
    intercept[IllegalArgumentException](new SimilarRepos(index384, src).search("   ", embedder))
    assertEquals(Embedder.Dim, index384.dim)
  }

  test("cosine: exact for any length, 0 for an all-zero vector, refuses different sizes") {
    assertEqualsDouble(SimilarRepos.cosine(Array(2.0, 0.0), Array(5.0, 0.0)), 1.0, 1e-12)
    assertEqualsDouble(SimilarRepos.cosine(Array(1.0, 0.0), Array(0.0, 3.0)), 0.0, 1e-12)
    assertEqualsDouble(SimilarRepos.cosine(Array(1.0, 1.0), Array(-1.0, -1.0)), -1.0, 1e-12)
    assertEquals(SimilarRepos.cosine(Array(0.0, 0.0), Array(1.0, 0.0)), 0.0)
    intercept[IllegalArgumentException](SimilarRepos.cosine(Array(1.0), Array(1.0, 0.0)))
  }
}
