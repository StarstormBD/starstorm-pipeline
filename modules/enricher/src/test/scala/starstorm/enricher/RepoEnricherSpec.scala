package starstorm.enricher

import java.time.Instant

import starstorm.common.model.{EnrichReason, RepoToEnrich, TextSource}
import starstorm.enricher.embed.FakeEmbedder
import starstorm.enricher.github.GitHubRepo
import starstorm.enricher.lsh.LshIndex

/** RepoEnricher's decisions, with a fake embedder and a store that only records the calls. */
class RepoEnricherSpec extends munit.FunSuite {

  private val at  = Instant.parse("2025-03-12T15:05:00Z")
  private val lsh = LshIndex.create(seed = 42L)

  /** Records every call; `acceptDescriptionOnly` is what storeDescriptionOnly answers. */
  final class RecordingStore(acceptDescriptionOnly: Boolean = true) extends RepoStore {
    var descriptionOnly: Vector[(String, String, Option[Searchable])]     = Vector.empty
    var fetched: Vector[(String, GitHubRepo, Instant, Option[Searchable])] = Vector.empty
    var notFound: Vector[(String, Instant)]                                = Vector.empty

    override def storeDescriptionOnly(repo: String, description: String, s: Option[Searchable]): Boolean = {
      descriptionOnly :+= ((repo, description, s)); acceptDescriptionOnly
    }
    override def storeFetched(repo: String, github: GitHubRepo, enrichedAt: Instant, s: Option[Searchable]): Unit =
      fetched :+= ((repo, github, enrichedAt, s))
    override def storeNotFound(repo: String, enrichedAt: Instant): Unit = notFound :+= ((repo, enrichedAt))
  }

  private def descOnly(description: Option[String]) =
    RepoToEnrich("owner/repo", EnrichReason.DescriptionOnly, description, at)

  /** The Searchable a given text must produce: its embedding and the band keys of that same embedding. */
  private def expected(text: String, source: String): Searchable = {
    val v = new FakeEmbedder().embed(text)
    Searchable(v, source, lsh.bandKeys(v))
  }

  test("description-only: embeds the description, textSource description, 16 matching band keys") {
    val store = new RecordingStore()
    val e     = new FakeEmbedder()
    assert(new RepoEnricher(e, lsh, store).enrichDescriptionOnly(descOnly(Some("MCP server for databases"))))
    val (repo, desc, s) = store.descriptionOnly.head
    assertEquals((repo, desc), ("owner/repo", "MCP server for databases"))
    assertEquals(s, Some(expected("MCP server for databases", TextSource.Description)))
    assertEquals(s.get.lshBands.length, 16)
    assertEquals(e.calls, Vector("MCP server for databases"))
  }

  test("description-only: returns false when the store refuses (repo already fetched)") {
    val store = new RecordingStore(acceptDescriptionOnly = false)
    assert(!new RepoEnricher(new FakeEmbedder(), lsh, store).enrichDescriptionOnly(descOnly(Some("x"))))
  }

  test("description-only: no or blank description -> nothing embedded or stored") {
    val store = new RecordingStore()
    val e     = new FakeEmbedder()
    val r     = new RepoEnricher(e, lsh, store)
    assert(!r.enrichDescriptionOnly(descOnly(None)))
    assert(!r.enrichDescriptionOnly(descOnly(Some("  \n"))))
    assertEquals(store.descriptionOnly, Vector.empty)
    assertEquals(e.calls, Vector.empty)
  }

  test("description-only: other reasons are rejected") {
    val r = new RepoEnricher(new FakeEmbedder(), lsh, new RecordingStore())
    intercept[IllegalArgumentException](r.enrichDescriptionOnly(descOnly(Some("x")).copy(reason = EnrichReason.Attention)))
  }

  test("fetched with a README: embeds the README") {
    val store = new RecordingStore()
    val gh    = GitHubRepo(Some("# Tool\nDoes things"), Some("A tool"), Seq("cli"))
    new RepoEnricher(new FakeEmbedder(), lsh, store).enrichFetched("owner/repo", gh, at)
    assertEquals(store.fetched, Vector(("owner/repo", gh, at, Some(expected("# Tool\nDoes things", TextSource.Readme)))))
  }

  test("fetched without a README (missing or blank): falls back to the description") {
    for (readme <- Seq(None, Some("   "))) {
      val store = new RecordingStore()
      new RepoEnricher(new FakeEmbedder(), lsh, store).enrichFetched("owner/repo", GitHubRepo(readme, Some("A tool"), Nil), at)
      val (_, gh, _, s) = store.fetched.head
      assertEquals(gh.readme, None) // a blank README is stored as missing
      assertEquals(s, Some(expected("A tool", TextSource.Description)))
    }
  }

  test("fetched with no text at all: stored without an embedding, nothing embedded") {
    val store = new RecordingStore()
    val e     = new FakeEmbedder()
    new RepoEnricher(e, lsh, store).enrichFetched("owner/repo", GitHubRepo(None, Some(" "), Seq("x")), at)
    assertEquals(store.fetched, Vector(("owner/repo", GitHubRepo(None, None, Seq("x")), at, None)))
    assertEquals(e.calls, Vector.empty)
  }

  test("not found: only the status call, nothing embedded") {
    val store = new RecordingStore()
    val e     = new FakeEmbedder()
    new RepoEnricher(e, lsh, store).markNotFound("owner/repo", at)
    assertEquals(store.notFound, Vector(("owner/repo", at)))
    assertEquals(e.calls, Vector.empty)
  }

  /** An embedder whose model fails. */
  private final class FailingEmbedder extends starstorm.enricher.embed.Embedder {
    override def embed(text: String): Seq[Double] = throw new IllegalStateException("model failed")
    override def close(): Unit                    = ()
  }

  test("embedder failure: the exception reaches the caller and nothing is stored") {
    val store = new RecordingStore()
    val r     = new RepoEnricher(new FailingEmbedder, lsh, store)
    intercept[IllegalStateException](r.enrichDescriptionOnly(descOnly(Some("desc"))))
    intercept[IllegalStateException](r.enrichFetched("owner/repo", GitHubRepo(Some("readme"), None, Nil), at))
    assertEquals((store.descriptionOnly, store.fetched, store.notFound), (Vector.empty, Vector.empty, Vector.empty))
  }

  test("README size: utf8Length counts UTF-8 bytes (1, 2, 3 and 4-byte characters)") {
    assertEquals(RepoEnricher.utf8Length("a"), 1L)
    assertEquals(RepoEnricher.utf8Length("é"), 2L)
    assertEquals(RepoEnricher.utf8Length("日"), 3L)
    assertEquals(RepoEnricher.utf8Length("🚀"), 4L) // one surrogate pair
    assertEquals(RepoEnricher.utf8Length("a é 日 🚀"), "a é 日 🚀".getBytes("UTF-8").length.toLong)
  }

  test("README size: exactly the limit is accepted; one byte more is rejected") {
    val max = RepoEnricher.MaxReadmeBytes.toInt
    RepoEnricher.checkReadmeSize("owner/repo", "a" * max)
    val e = intercept[ReadmeTooLarge](RepoEnricher.checkReadmeSize("owner/repo", "a" * (max + 1)))
    assertEquals((e.repo, e.bytes, e.limit), ("owner/repo", max + 1L, RepoEnricher.MaxReadmeBytes))
  }

  test("README size: the limit is in UTF-8 bytes, not characters") {
    val chars = (RepoEnricher.MaxReadmeBytes / 2 + 1).toInt // fewer characters than the limit, but 2 bytes each
    intercept[ReadmeTooLarge](RepoEnricher.checkReadmeSize("owner/repo", "é" * chars))
  }

  test("an oversized README: ReadmeTooLarge, nothing embedded or stored, no silent truncation") {
    val store = new RecordingStore()
    val e     = new FakeEmbedder()
    val huge  = "a" * (RepoEnricher.MaxReadmeBytes.toInt + 1)
    intercept[ReadmeTooLarge](new RepoEnricher(e, lsh, store).enrichFetched("owner/repo", GitHubRepo(Some(huge), Some("d"), Nil), at))
    assertEquals(store.fetched, Vector.empty)
    assertEquals(e.calls, Vector.empty)
  }

  test("an LSH index for another embedding size is rejected") {
    intercept[IllegalArgumentException](new RepoEnricher(new FakeEmbedder(), LshIndex.create(1L, dim = 10), new RecordingStore()))
  }
}
