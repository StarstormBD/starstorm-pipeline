package starstorm.common.enrich

import java.io.{ByteArrayOutputStream, DataInputStream, ByteArrayInputStream}
import java.util.UUID
import java.util.concurrent.TimeUnit

import scala.util.Try

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients, MongoDatabase}
import org.apache.spark.util.sketch.BloomFilter
import org.bson.Document

import starstorm.common.config.{EnrichChecker, EnrichConfig}
import starstorm.common.model.EnrichStatus
import starstorm.common.mongo.Collections

/** The "already enriched?" check (STA-22; FR-008, R6, US3 scenario 2) in both implementations. */
class EnrichedReposSpec extends munit.FunSuite {

  private val exactConfig = EnrichConfig(EnrichChecker.Exact, bloomExpectedRepos = 50000, bloomFpp = 0.01)
  private val bloomConfig = exactConfig.copy(checker = EnrichChecker.Bloom)

  /** Repo-like names, distinct across prefixes. */
  private def names(prefix: String, n: Int): IndexedSeq[String] = (0 until n).map(i => s"$prefix-org$i/repo-$i")

  test("US3 scenario 2: once added, a repo is never fetched again; never added, it is fetched (both kinds)") {
    Seq(exactConfig, bloomConfig).foreach { config =>
      val checker = EnrichedRepos.create(config)
      assert(!checker.mightContain("microsoft/typescript-go"), config.checker)
      checker.add("microsoft/typescript-go")
      assert(checker.mightContain("microsoft/typescript-go"), config.checker)
      assert(!checker.mightContain("microsoft/TypeScript"), s"${config.checker}: names are kept as given")
    }
  }

  test("a restart rebuilds the checker from the enriched names: every one of them is still known") {
    val enriched = names("fetched", 20000)
    Seq(exactConfig, bloomConfig).foreach { config =>
      val before = EnrichedRepos.create(config)
      enriched.foreach(before.add)
      val after = EnrichedRepos.create(config, enriched.iterator)
      assert(enriched.forall(after.mightContain), config.checker)
    }
  }

  test("create picks the implementation from enrich.checker and refuses an unknown one") {
    assert(EnrichedRepos.create(exactConfig).isInstanceOf[ExactEnrichedRepos])
    val bloom = EnrichedRepos.create(bloomConfig).asInstanceOf[BloomEnrichedRepos]
    assertEquals((bloom.expectedRepos, bloom.fpp), (50000L, 0.01))
    val e = intercept[IllegalArgumentException](EnrichedRepos.create(exactConfig.copy(checker = "cuckoo")))
    assert(e.getMessage.contains("""starstorm.enrich.checker = "cuckoo", expected one of bloom, exact"""), e.getMessage)
  }

  test("Bloom filled to its design load: no false negatives, false-positive rate about 1%") {
    val members = names("in", 50000)
    val bloom   = new BloomEnrichedRepos(50000, 0.01, members)
    assertEquals(members.count(r => !bloom.mightContain(r)), 0)

    val absent = names("out", 100000)
    val rate   = absent.count(bloom.mightContain).toDouble / absent.size
    // theory with Spark's sizing (479,296 bits, 7 hashes): 1.003%; sampling error over 100k names ±0.03%
    assert(rate > 0.008 && rate < 0.012, s"false-positive rate $rate")
    assertEqualsDouble(bloom.expectedFpp, 0.01, 0.0005)
    assertEquals(bloom.added, 50000L)
  }

  test("Bloom size: ERD §7's 479k bits and 7 hashes at n = 50,000, p = 1%; hashes as Spark chose them") {
    val bloom = new BloomEnrichedRepos(50000, 0.01)
    assertEquals(bloom.bitSize, 479296L) // 479,253 rounded up to 64-bit words: 59,912 bytes
    assertEquals(bloom.numHashFunctions, 7)
    assertEquals(bloom.expectedFpp, 0.0)
    Seq((50000L, 0.05), (50000L, 0.01), (50000L, 0.001), (10000L, 0.01), (100000L, 0.01)).foreach { case (n, p) =>
      assertEquals(BloomEnrichedRepos.numHashFunctions(n, p), sparkHashes(BloomFilter.create(n, p)), s"n=$n p=$p")
    }
    assert(bloom.toString.contains("479,296 bits, 7 hashes; 0 added"), bloom.toString)
  }

  test("Bloom refuses a size it can't build") {
    intercept[IllegalArgumentException](new BloomEnrichedRepos(0, 0.01))
    intercept[IllegalArgumentException](new BloomEnrichedRepos(1000, 1.0))
  }

  /** The hash count Spark stored: `writeTo` starts with the format version, then the number of hashes. */
  private def sparkHashes(filter: BloomFilter): Int = {
    val out = new ByteArrayOutputStream()
    filter.writeTo(out)
    val in = new DataInputStream(new ByteArrayInputStream(out.toByteArray))
    in.readInt() // version
    in.readInt()
  }
}

/** [[EnrichedRepos.load]] against a real MongoDB (`STARSTORM_TEST_MONGO_URI`, default localhost), in a
  * fresh database dropped afterwards. Skipped when no MongoDB answers.
  */
class EnrichedReposLoadSpec extends munit.FunSuite {

  private val uri = sys.env.getOrElse("STARSTORM_TEST_MONGO_URI", "mongodb://localhost:27017")

  private var client: MongoClient = _
  private var db: MongoDatabase   = _

  override def beforeAll(): Unit = {
    val settings = MongoClientSettings
      .builder()
      .applyConnectionString(new ConnectionString(uri))
      .applyToClusterSettings(b => { b.serverSelectionTimeout(2, TimeUnit.SECONDS); () })
      .build()
    val c = MongoClients.create(settings)
    val d = c.getDatabase(s"starstorm_test_${UUID.randomUUID().toString.take(8)}")
    if (Try(d.runCommand(new Document("ping", 1))).isSuccess) { client = c; db = d }
    else c.close()
  }

  override def afterAll(): Unit = if (client != null) {
    db.drop()
    client.close()
  }

  test("load: repos already fetched or not_found are known at startup; pending and Q1-only repos are not") {
    assume(db != null, s"no MongoDB at $uri")
    val repos = db.getCollection(Collections.Repos)
    def repo(id: String, status: Option[String]): Document = {
      val d = new Document("_id", id).append("totalStars", 3L) // a Q1 field, as in the real collection
      status.foreach(s => d.append("enrichStatus", s))
      d
    }
    repos.insertOne(repo("a/fetched", Some(EnrichStatus.Fetched)))
    repos.insertOne(repo("a/gone", Some(EnrichStatus.NotFound)))
    repos.insertOne(repo("a/pending", Some(EnrichStatus.Pending)))
    repos.insertOne(repo("a/q1-only", None))

    val config = EnrichConfig(EnrichChecker.Exact, 50000, 0.01)
    val exact  = EnrichedRepos.load(db, config).asInstanceOf[ExactEnrichedRepos]
    assertEquals(exact.size, 2)
    val bloom = EnrichedRepos.load(db, config.copy(checker = EnrichChecker.Bloom)).asInstanceOf[BloomEnrichedRepos]
    assertEquals(bloom.added, 2L)
    Seq(exact, bloom).foreach { checker =>
      assert(checker.mightContain("a/fetched") && checker.mightContain("a/gone"), checker.toString)
      assert(!checker.mightContain("a/pending") && !checker.mightContain("a/q1-only"), checker.toString)
    }
  }

  test("load on an empty repos collection gives an empty checker") {
    assume(db != null, s"no MongoDB at $uri")
    db.getCollection(Collections.Repos).drop()
    val bloom = EnrichedRepos.load(db, EnrichConfig(EnrichChecker.Bloom, 50000, 0.01)).asInstanceOf[BloomEnrichedRepos]
    assertEquals(bloom.added, 0L)
    assert(!bloom.mightContain("a/fetched"))
  }
}
