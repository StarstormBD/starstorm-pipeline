package starstorm.enricher

import java.time.{Instant, ZoneOffset}

import starstorm.common.enrich.{EnrichedRepos, ExactEnrichedRepos}
import starstorm.common.model.{EnrichReason, EnrichStatus, RepoToEnrich, TextSource}
import starstorm.enricher.embed.{Embedder, FakeEmbedder}
import starstorm.enricher.github._
import starstorm.enricher.lsh.LshIndex

/** EnrichProcessor's decisions, with fakes only: a scripted GitHub, an in-memory `repos`, a fake embedder. */
class EnrichProcessorSpec extends munit.FunSuite {
  import EnrichProcessorSpec._

  private val now = Instant.parse("2026-12-10T12:00:00Z")
  private val at  = Instant.parse("2025-03-12T15:10:00Z")
  private val lsh = LshIndex.create(seed = 42L)

  final class Env(
      val github: ScriptedGitHub = new ScriptedGitHub(),
      val repos: MemoryRepos = new MemoryRepos,
      val enriched: EnrichedRepos = new ExactEnrichedRepos(),
      val embedder: Embedder = new FakeEmbedder()
  ) {
    val processor = new EnrichProcessor(github, new RepoEnricher(embedder, lsh, repos), enriched, repos, java.time.Clock.fixed(now, ZoneOffset.UTC))
    def calls: Vector[String] = embedder match { case f: FakeEmbedder => f.calls; case _ => Vector.empty }
  }

  private def req(repo: String, reason: String, description: Option[String] = None) = RepoToEnrich(repo, reason, description, at)
  private def attention(repo: String) = req(repo, EnrichReason.Attention)
  private def alert(repo: String)     = req(repo, EnrichReason.Alert)

  private val tool = GitHubRepo(Some("# Tool\nDoes things"), Some("A tool"), Seq("cli"))

  test("description_only: the message's description is embedded with no GitHub call; not added to the checker") {
    val env = new Env()
    assertEquals(env.processor.process(req("u/web", EnrichReason.DescriptionOnly, Some("my website"))), Outcome.DescriptionStored)
    assertEquals(env.github.calls, Vector.empty)
    val row = env.repos.rows("u/web")
    assertEquals((row.status, row.description, row.searchable.map(_.textSource)), (EnrichStatus.Pending, Some("my website"), Some(TextSource.Description)))
    assert(!env.enriched.mightContain("u/web"))
  }

  test("description_only without a description, or for an already fetched repo: ignored, no GitHub call") {
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)))
    assertEquals(env.processor.process(req("u/web", EnrichReason.DescriptionOnly, None)), Outcome.DescriptionIgnored)
    env.processor.process(attention("o/tool"))
    assertEquals(env.processor.process(req("o/tool", EnrichReason.DescriptionOnly, Some("late"))), Outcome.DescriptionIgnored)
    assertEquals(env.repos.rows("o/tool").searchable.map(_.textSource), Some(TextSource.Readme))
    assertEquals(env.github.calls, Vector("o/tool"))
  }

  test("attention, new repo with a README: fetched, README embedded, enrichedAt = time of the call, added to the checker") {
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)))
    assertEquals(env.processor.process(attention("o/tool")), Outcome.Fetched)
    val row = env.repos.rows("o/tool")
    assertEquals((row.status, row.readme, row.enrichedAt), (EnrichStatus.Fetched, tool.readme, Some(now)))
    assertEquals(row.searchable.map(_.textSource), Some(TextSource.Readme))
    assertEquals(env.calls, Vector("# Tool\nDoes things"))
    assert(env.enriched.mightContain("o/tool"))
  }

  test("duplicate messages (attention, then alert, then attention): GitHub is called once") {
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)))
    val outcomes = Seq(attention("o/tool"), alert("o/tool"), attention("o/tool")).map(env.processor.process)
    assertEquals(outcomes, Seq(Outcome.Fetched, Outcome.AlreadyEnriched, Outcome.AlreadyEnriched))
    assertEquals(env.github.calls, Vector("o/tool"))
  }

  test("after a restart: a repo already in repos (and in the loaded checker) is not fetched again") {
    val repos = new MemoryRepos
    repos.rows += "o/tool" -> Row(EnrichStatus.Fetched, Some("r"), None, None, Some(now))
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)), repos = repos, enriched = new ExactEnrichedRepos(Seq("o/tool")))
    assertEquals(env.processor.process(alert("o/tool")), Outcome.AlreadyEnriched)
    assertEquals(env.github.calls, Vector.empty)
  }

  test("checker false positive: 'probably enriched' is checked in repos, and the repo is fetched") {
    val yes = new AlwaysYes
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)), enriched = yes)
    assertEquals(env.processor.process(attention("o/tool")), Outcome.Fetched)
    assertEquals(env.github.calls, Vector("o/tool"))
    assertEquals(yes.added, Vector("o/tool"))
  }

  test("a pending description-only repo is fetched when it qualifies, and switches to its README") {
    val env = new Env(github = new ScriptedGitHub(Map("u/web" -> GitHubRepo(Some("README text"), Some("my website"), Nil))))
    env.processor.process(req("u/web", EnrichReason.DescriptionOnly, Some("my website")))
    assertEquals(env.processor.process(attention("u/web")), Outcome.Fetched)
    assertEquals(env.repos.rows("u/web").searchable.map(_.textSource), Some(TextSource.Readme))
  }

  test("deleted or renamed repo: not_found, added to the checker, never fetched again; a description embedding is kept") {
    val env = new Env()
    env.processor.process(req("u/gone", EnrichReason.DescriptionOnly, Some("old desc")))
    assertEquals(env.processor.process(alert("u/gone")), Outcome.NotFound)
    val row = env.repos.rows("u/gone")
    assertEquals((row.status, row.enrichedAt, row.searchable.map(_.textSource)), (EnrichStatus.NotFound, Some(now), Some(TextSource.Description)))
    assertEquals(env.processor.process(attention("u/gone")), Outcome.AlreadyEnriched)
    assertEquals(env.github.calls, Vector("u/gone"))
  }

  test("repo without a README: fetched, its description embedded") {
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> GitHubRepo(None, Some("A tool"), Seq("cli")))))
    assertEquals(env.processor.process(attention("o/tool")), Outcome.Fetched)
    val row = env.repos.rows("o/tool")
    assertEquals((row.status, row.readme, row.searchable.map(_.textSource)), (EnrichStatus.Fetched, None, Some(TextSource.Description)))
    assertEquals(env.calls, Vector("A tool"))
  }

  test("README over 15 MiB: no crash, stored without it, the description embedded instead (no truncation)") {
    val huge = "a" * (RepoEnricher.MaxReadmeBytes.toInt + 1)
    val env  = new Env(github = new ScriptedGitHub(Map("o/big" -> GitHubRepo(Some(huge), Some("Big repo"), Seq("x")))))
    assertEquals(env.processor.process(attention("o/big")), Outcome.Fetched)
    val row = env.repos.rows("o/big")
    assertEquals((row.status, row.readme, row.description), (EnrichStatus.Fetched, None, Some("Big repo")))
    assertEquals(row.searchable.map(_.textSource), Some(TextSource.Description))
    assertEquals(env.calls, Vector("Big repo"))
    assert(env.enriched.mightContain("o/big"))
  }

  test("README over 15 MiB and no description: fetched with no embedding") {
    val huge = "a" * (RepoEnricher.MaxReadmeBytes.toInt + 1)
    val env  = new Env(github = new ScriptedGitHub(Map("o/big" -> GitHubRepo(Some(huge), None, Nil))))
    assertEquals(env.processor.process(attention("o/big")), Outcome.Fetched)
    assertEquals(env.repos.rows("o/big").searchable, None)
    assertEquals(env.calls, Vector.empty)
  }

  test("GitHub rejects the request (4xx): skipped, nothing stored, not added; a later request tries again") {
    val gh  = new ScriptedGitHub(Map("o/tool" -> tool), failures = Map("o/tool" -> new GitHubRejected("o/tool", 422, "Unprocessable")))
    val env = new Env(github = gh)
    assertEquals(env.processor.process(attention("o/tool")), Outcome.Skipped)
    assertEquals(env.repos.rows.get("o/tool"), None)
    assert(!env.enriched.mightContain("o/tool"))
    gh.failures = Map.empty
    assertEquals(env.processor.process(attention("o/tool")), Outcome.Fetched)
    assertEquals(gh.calls, Vector("o/tool", "o/tool"))
  }

  test("a stop while GitHub is awaited is thrown, never taken as a skip (InterruptedException, Kafka wakeup and interrupt)") {
    val stops = Seq(
      new InterruptedException("stopping"),
      new org.apache.kafka.common.errors.WakeupException(),
      new org.apache.kafka.common.errors.InterruptException(new InterruptedException("x"))
    )
    for (stop <- stops) {
      val env = new Env(github = new ScriptedGitHub(failures = Map("o/tool" -> stop)))
      // munit's intercept lets InterruptedException through (it counts it as fatal), so catch by hand
      val thrown =
        try { env.processor.process(alert("o/tool")); fail("expected an exception") }
        catch { case e: Throwable if !e.isInstanceOf[munit.FailException] => e }
      assert(thrown eq stop, s"expected ${stop.getClass.getSimpleName}, got $thrown")
      assertEquals(env.repos.rows.get("o/tool"), None)
      assert(!env.enriched.mightContain("o/tool"))
      Thread.interrupted() // Kafka's InterruptException sets the interrupt flag; clear it for the next test
    }
  }

  test("bad messages are skipped: unknown reason (no call), malformed repo name") {
    val gh  = new ScriptedGitHub(failures = Map("noslash" -> new IllegalArgumentException("""repo "noslash" is not "owner/name"""")))
    val env = new Env(github = gh)
    assertEquals(env.processor.process(req("o/tool", "popular")), Outcome.Skipped)
    assertEquals(env.processor.process(attention("noslash")), Outcome.Skipped)
    assertEquals(gh.calls, Vector("noslash"))
    assertEquals(env.repos.rows, Map.empty[String, Row])
  }

  test("model failure on one text: skipped, not added to the checker") {
    val failing = new Embedder {
      override def embed(text: String): Seq[Double] = throw new IllegalStateException("model failed")
      override def close(): Unit                    = ()
    }
    val env = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)), embedder = failing)
    assertEquals(env.processor.process(attention("o/tool")), Outcome.Skipped)
    assertEquals(env.repos.rows.get("o/tool"), None)
    assert(!env.enriched.mightContain("o/tool"))
  }

  test("errors that hit every message are thrown, so the message is not committed: MongoDB down, all tokens refused") {
    val down = new MemoryRepos
    down.failWith = Some(new com.mongodb.MongoTimeoutException("no server"))
    val env1 = new Env(github = new ScriptedGitHub(Map("o/tool" -> tool)), repos = down)
    intercept[com.mongodb.MongoTimeoutException](env1.processor.process(attention("o/tool")))
    assert(!env1.enriched.mightContain("o/tool"))

    val env2 = new Env(github = new ScriptedGitHub(failures = Map("o/tool" -> new NoUsableToken("all refused"))))
    intercept[NoUsableToken](env2.processor.process(attention("o/tool")))
  }
}

object EnrichProcessorSpec {

  /** GitHub answering from a map (missing repo = NotFound), or throwing what `failures` says. */
  final class ScriptedGitHub(var repos: Map[String, GitHubRepo] = Map.empty, var failures: Map[String, Throwable] = Map.empty)
      extends GitHubClient {
    var calls: Vector[String] = Vector.empty
    override def fetch(repo: String): GitHubResult = {
      calls :+= repo
      failures.get(repo).foreach(e => throw e)
      repos.get(repo).fold[GitHubResult](GitHubResult.NotFound)(GitHubResult.Found)
    }
  }

  final case class Row(status: String, readme: Option[String], description: Option[String], searchable: Option[Searchable], enrichedAt: Option[Instant])

  /** `repos` in memory, with MongoRepoStore's rules (a description-only write never replaces GitHub data). */
  final class MemoryRepos extends RepoStore with EnrichStatusLookup {
    var rows: Map[String, Row] = Map.empty
    var failWith: Option[RuntimeException] = None

    private def check(): Unit = failWith.foreach(e => throw e)

    override def isEnriched(repo: String): Boolean = {
      check(); rows.get(repo).exists(r => r.status == EnrichStatus.Fetched || r.status == EnrichStatus.NotFound)
    }
    override def storeDescriptionOnly(repo: String, description: String, s: Option[Searchable]): Boolean = {
      check()
      if (isEnriched(repo)) false
      else { rows += repo -> Row(EnrichStatus.Pending, None, Some(description), s, None); true }
    }
    override def storeFetched(repo: String, gh: GitHubRepo, enrichedAt: Instant, s: Option[Searchable]): Unit = {
      check()
      val old = rows.get(repo)
      rows += repo -> Row(
        EnrichStatus.Fetched,
        gh.readme.orElse(old.flatMap(_.readme)),
        gh.description.orElse(old.flatMap(_.description)),
        s.orElse(old.flatMap(_.searchable)),
        Some(enrichedAt)
      )
    }
    override def storeNotFound(repo: String, enrichedAt: Instant): Unit = {
      check()
      val old = rows.get(repo)
      rows += repo -> Row(EnrichStatus.NotFound, None, old.flatMap(_.description), old.flatMap(_.searchable), Some(enrichedAt))
    }
  }

  /** A checker that always says "probably enriched", like a Bloom filter answering a false positive. */
  final class AlwaysYes extends EnrichedRepos {
    var added: Vector[String] = Vector.empty
    override def mightContain(repo: String): Boolean = true
    override def add(repo: String): Unit             = added :+= repo
  }
}
