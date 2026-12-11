package starstorm.enricher

import java.time.Instant
import java.util.Date
import java.util.concurrent.{Callable, CountDownLatch, Executors, TimeUnit}

import scala.collection.JavaConverters._

import com.mongodb.{ErrorCategory, MongoWriteException, ServerAddress, WriteError}
import com.mongodb.client.model.{CreateCollectionOptions, Filters, UpdateOptions, ValidationOptions}
import org.bson.{BsonDocument, Document}

import starstorm.common.model.{EnrichReason, EnrichStatus, RepoToEnrich, TextSource}
import starstorm.common.mongo.Collections
import starstorm.enricher.embed.{Embedder, FakeEmbedder}
import starstorm.enricher.github.GitHubRepo
import starstorm.enricher.lsh.LshIndex

/** RepoEnricher + MongoRepoStore against a real MongoDB (skipped without one), plus the retry rule. */
class MongoRepoStoreSpec extends MongoTestSupport {

  private val repo = "owner/repo"
  private val t1   = Instant.parse("2025-03-12T15:05:00Z")
  private val t2   = Instant.parse("2025-03-12T16:00:00Z")
  private val lsh  = LshIndex.create(seed = 42L)

  private def store    = new MongoRepoStore(db)
  private def enricher = new RepoEnricher(new FakeEmbedder(), lsh, store)
  private def repos    = db.getCollection(Collections.Repos)
  private def doc: Document = repos.find(Filters.eq("_id", repo)).first()

  private def descOnly(d: String, r: String = repo) = RepoToEnrich(r, EnrichReason.DescriptionOnly, Some(d), t1)

  private def embedding(d: Document): Seq[Double] = d.getList("embedding", classOf[java.lang.Double]).asScala.map(_.doubleValue).toList
  private def list(d: Document, field: String): Seq[String] = d.getList(field, classOf[String]).asScala.toList

  /** embedding, textSource and lshBands agree with each other, and with the embedding of `text`. */
  private def assertSearchable(d: Document, text: String, source: String): Unit = {
    val v = new FakeEmbedder().embed(text)
    assertEquals(d.getString("textSource"), source)
    embedding(d).zip(v).foreach { case (a, b) => assertEqualsDouble(a, b, 0.0) }
    assertEquals(embedding(d).length, 384)
    assertEquals(list(d, "lshBands"), lsh.bandKeys(embedding(d)))
    assertEquals(list(d, "lshBands").length, 16)
  }

  private def duplicateKey = new MongoWriteException(new WriteError(11000, "E11000 duplicate key", new BsonDocument()), new ServerAddress(), java.util.Collections.emptySet[String]())
  private def otherError   = new MongoWriteException(new WriteError(121, "Document failed validation", new BsonDocument()), new ServerAddress(), java.util.Collections.emptySet[String]())

  // --- the retry rule (no MongoDB needed) ---

  test("retryOnDuplicateKey: success needs no retry") {
    var retried = false
    assert(MongoRepoStore.retryOnDuplicateKey(() => (), () => { retried = true; true }))
    assert(!retried)
  }

  test("retryOnDuplicateKey: after a duplicate key, the retry's answer is returned (race won or genuinely fetched)") {
    assert(MongoRepoStore.retryOnDuplicateKey(() => throw duplicateKey, () => true))   // concurrent insert: written on retry
    assert(!MongoRepoStore.retryOnDuplicateKey(() => throw duplicateKey, () => false)) // already fetched: not written
  }

  test("retryOnDuplicateKey: any other MongoDB error is thrown, with no retry") {
    var retried = false
    val e       = intercept[MongoWriteException](MongoRepoStore.retryOnDuplicateKey(() => throw otherError, () => { retried = true; true }))
    assertEquals(e.getError.getCode, 121)
    assert(!retried)
  }

  // --- MongoDB ---

  test("ensureIndexes creates the lshBands index") {
    needsMongo()
    store.ensureIndexes()
    store.ensureIndexes() // idempotent
    val keys = repos.listIndexes().asScala.map(_.get("key", classOf[Document]).keySet().asScala.toSet).toList
    assert(keys.contains(Set("lshBands")), s"indexes: $keys")
  }

  test("description-only creates a pending, searchable repo without enrichedAt, topics []") {
    needsMongo()
    assert(enricher.enrichDescriptionOnly(descOnly("MCP server for databases")))
    val d = doc
    assertEquals(d.getString("enrichStatus"), EnrichStatus.Pending)
    assertEquals(d.getString("description"), "MCP server for databases")
    assert(!d.containsKey("enrichedAt"))
    assertEquals(list(d, "topics"), Nil)
    assertSearchable(d, "MCP server for databases", TextSource.Description)
  }

  test("Q1's fields are never touched (only the enricher's fields are set)") {
    needsMongo()
    repos.insertOne(new Document("_id", repo).append("totalStars", 7L).append("peakAttention", 12L).append("firstSeen", Date.from(t1)))
    enricher.enrichDescriptionOnly(descOnly("desc"))
    enricher.enrichFetched(repo, GitHubRepo(Some("readme"), None, Nil), t2)
    enricher.markNotFound(repo, t2)
    val d = doc
    assertEquals(d.getLong("totalStars").longValue, 7L)
    assertEquals(d.getLong("peakAttention").longValue, 12L)
    assertEquals(d.getDate("firstSeen").toInstant, t1)
  }

  test("text starting with $ is stored as is, not read as a field path") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("$HOME dotfiles manager"))
    assertEquals(doc.getString("description"), "$HOME dotfiles manager")
    enricher.enrichFetched(repo, GitHubRepo(Some("$$ROOT is not a variable"), Some("$description"), Seq("$topic")), t2)
    val d = doc
    assertEquals(d.getString("readme"), "$$ROOT is not a variable")
    assertEquals(d.getString("description"), "$description")
    assertEquals(list(d, "topics"), List("$topic"))
  }

  test("a description-only repo switches to its README when fetched") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("short description"))
    enricher.enrichFetched(repo, GitHubRepo(Some("# Full README"), Some("GitHub description"), Seq("mcp", "db")), t2)
    val d = doc
    assertEquals(d.getString("enrichStatus"), EnrichStatus.Fetched)
    assertEquals(d.getDate("enrichedAt").toInstant, t2)
    assertEquals(d.getString("readme"), "# Full README")
    assertEquals(d.getString("description"), "GitHub description")
    assertEquals(list(d, "topics"), List("mcp", "db"))
    assertSearchable(d, "# Full README", TextSource.Readme)
  }

  test("a late description-only message never overwrites a README embedding") {
    needsMongo()
    enricher.enrichFetched(repo, GitHubRepo(Some("# README"), None, Nil), t2)
    val before = doc
    assert(!enricher.enrichDescriptionOnly(descOnly("late description")))
    assertEquals(doc, before)
    assertEquals(repos.countDocuments(), 1L)
  }

  test("a late description-only message does not change a not_found repo") {
    needsMongo()
    enricher.markNotFound(repo, t2)
    val before = doc
    assert(!enricher.enrichDescriptionOnly(descOnly("late description")))
    assertEquals(doc, before)
  }

  test("a second description-only message for a pending repo replaces the first") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("first"))
    assert(enricher.enrichDescriptionOnly(descOnly("second")))
    assertSearchable(doc, "second", TextSource.Description)
  }

  test("description-only keeps topics already on the document") {
    needsMongo()
    repos.insertOne(new Document("_id", repo).append("topics", java.util.Arrays.asList("kept")))
    enricher.enrichDescriptionOnly(descOnly("desc"))
    assertEquals(list(doc, "topics"), List("kept"))
  }

  test("race: description-only writes running at the same time as Q1-style inserts are never lost") {
    needsMongo()
    val n    = 200
    val pool = Executors.newFixedThreadPool(16)
    try {
      val tasks = (0 until n).flatMap { i =>
        val r     = s"race/repo-$i"
        val start = new CountDownLatch(1)
        val q1 = new Callable[Boolean] { // like Q1's $merge: upsert of its own field by _id
          def call(): Boolean = {
            start.await()
            repos.updateOne(Filters.eq("_id", r), new Document("$set", new Document("totalStars", 1L)), new UpdateOptions().upsert(true))
            true
          }
        }
        val enrich = new Callable[Boolean] {
          def call(): Boolean = { start.countDown(); enricher.enrichDescriptionOnly(descOnly(s"description $i", r)) }
        }
        Seq(q1, enrich)
      }
      val results = pool.invokeAll(tasks.asJava).asScala.map(_.get(60, TimeUnit.SECONDS))
      assert(results.forall(identity), "a description-only write was reported as not stored")
      (0 until n).foreach { i =>
        val d = repos.find(Filters.eq("_id", s"race/repo-$i")).first()
        assertEquals(d.getLong("totalStars").longValue, 1L)
        assertEquals(d.getString("enrichStatus"), EnrichStatus.Pending)
        assertSearchable(d, s"description $i", TextSource.Description)
      }
      assertEquals(repos.countDocuments(), n.toLong)
    } finally pool.shutdownNow()
  }

  test("fetched without a README embeds the GitHub description") {
    needsMongo()
    enricher.enrichFetched(repo, GitHubRepo(None, Some("A Rust JSON parser"), Nil), t2)
    val d = doc
    assert(!d.containsKey("readme"))
    assertSearchable(d, "A Rust JSON parser", TextSource.Description)
  }

  test("fetched with no text keeps the existing description embedding and its band keys") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("create-event description"))
    enricher.enrichFetched(repo, GitHubRepo(None, None, Nil), t2)
    val d = doc
    assertEquals(d.getString("enrichStatus"), EnrichStatus.Fetched)
    assertEquals(d.getString("description"), "create-event description")
    assertSearchable(d, "create-event description", TextSource.Description)
  }

  test("fetched with no text for a new repo: no embedding, lshBands [] and topics as given") {
    needsMongo()
    enricher.enrichFetched(repo, GitHubRepo(None, None, Nil), t2)
    val d = doc
    assert(!d.containsKey("embedding") && !d.containsKey("textSource"))
    assertEquals(list(d, "lshBands"), Nil)
    assertEquals(list(d, "topics"), Nil)
  }

  test("not_found keeps the existing description embedding and its band keys") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("create-event description"))
    enricher.markNotFound(repo, t2)
    val d = doc
    assertEquals(d.getString("enrichStatus"), EnrichStatus.NotFound)
    assertEquals(d.getDate("enrichedAt").toInstant, t2)
    assertSearchable(d, "create-event description", TextSource.Description)
  }

  test("not_found for an unknown repo: no embedding, topics [] and lshBands []") {
    needsMongo()
    enricher.markNotFound(repo, t2)
    val d = doc
    assertEquals(d.getString("enrichStatus"), EnrichStatus.NotFound)
    assert(!d.containsKey("embedding") && !d.containsKey("textSource"))
    assertEquals(list(d, "topics"), Nil)
    assertEquals(list(d, "lshBands"), Nil)
  }

  test("a MongoDB error other than a duplicate key reaches the caller (no write is reported as skipped)") {
    needsMongo()
    // A validator every enricher write fails: MongoDB refuses with DocumentValidationFailure (code 121).
    db.createCollection(
      Collections.Repos,
      new CreateCollectionOptions().validationOptions(new ValidationOptions().validator(new Document("description", new Document("$type", "int"))))
    )
    val e1 = intercept[MongoWriteException](enricher.enrichDescriptionOnly(descOnly("desc")))
    assertNotEquals(e1.getError.getCategory, ErrorCategory.DUPLICATE_KEY)
    intercept[MongoWriteException](enricher.enrichFetched(repo, GitHubRepo(Some("readme"), Some("d"), Nil), t2))
    intercept[MongoWriteException](enricher.markNotFound(repo, t2))
    assertEquals(repos.countDocuments(), 0L)
  }

  test("embedder failure: the exception reaches the caller and the stored repo is unchanged") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("original"))
    val before = doc
    val failing = new RepoEnricher(
      new Embedder {
        def embed(text: String): Seq[Double] = throw new IllegalStateException("model failed")
        def close(): Unit                    = ()
      },
      lsh,
      store
    )
    intercept[IllegalStateException](failing.enrichFetched(repo, GitHubRepo(Some("new README"), None, Seq("t")), t2))
    intercept[IllegalStateException](failing.enrichDescriptionOnly(descOnly("other")))
    assertEquals(doc, before)
  }

  test("near 16 MB: a README of exactly the limit (15 MiB) is stored whole with its embedding") {
    needsMongo()
    val readme = "a" * RepoEnricher.MaxReadmeBytes.toInt
    repos.insertOne(new Document("_id", repo).append("totalStars", 7L))
    enricher.enrichFetched(repo, GitHubRepo(Some(readme), Some("x" * 350), (1 to 20).map(i => s"topic-number-$i")), t2)
    val d = doc
    assertEquals(d.getString("readme").length, readme.length) // not truncated
    assertSearchable(d, readme, TextSource.Readme)
    assertEquals(d.getLong("totalStars").longValue, 7L)
  }

  test("over the limit: ReadmeTooLarge before any write, the stored repo is unchanged") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("create-event description"))
    val before = doc
    val huge   = "a" * (RepoEnricher.MaxReadmeBytes.toInt + 1)
    intercept[ReadmeTooLarge](enricher.enrichFetched(repo, GitHubRepo(Some(huge), None, Nil), t2))
    assertEquals(doc, before)
  }

  test("the limit is needed: a 16 MiB README written directly is refused, and the error is not swallowed") {
    needsMongo()
    val tooBig = "a" * (16 * 1024 * 1024)
    intercept[RuntimeException](store.storeFetched(repo, GitHubRepo(Some(tooBig), None, Nil), t2, None))
    assertEquals(repos.countDocuments(), 0L)
  }

  test("isEnriched: true only for fetched and not_found; false for pending, Q1-only and unknown repos") {
    needsMongo()
    enricher.enrichDescriptionOnly(descOnly("desc", "u/pending"))
    enricher.enrichFetched("u/fetched", GitHubRepo(Some("readme"), None, Nil), t2)
    enricher.markNotFound("u/gone", t2)
    repos.insertOne(new Document("_id", "u/q1-only").append("totalStars", 5L))
    val answers = Seq("u/pending", "u/fetched", "u/gone", "u/q1-only", "u/unknown").map(r => r -> store.isEnriched(r)).toMap
    assertEquals(answers, Map("u/pending" -> false, "u/fetched" -> true, "u/gone" -> true, "u/q1-only" -> false, "u/unknown" -> false))
  }
}
