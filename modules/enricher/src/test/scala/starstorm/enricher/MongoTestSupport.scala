package starstorm.enricher

import java.util.UUID
import java.util.concurrent.TimeUnit

import scala.util.Try

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients, MongoDatabase}
import org.bson.Document

/** For tests that need a real MongoDB. Uses `STARSTORM_TEST_MONGO_URI` (default mongodb://localhost:27017)
  * and a fresh database `starstorm_test_<random>`, dropped afterwards, so real data is never touched.
  * When no MongoDB answers, every test that calls `needsMongo()` is skipped.
  */
trait MongoTestSupport extends munit.FunSuite {

  private val uri = sys.env.getOrElse("STARSTORM_TEST_MONGO_URI", "mongodb://localhost:27017")

  private var client: MongoClient = _
  protected var db: MongoDatabase = _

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

  /** Clears the test database before each test, so tests do not depend on each other. */
  override def beforeEach(context: BeforeEach): Unit = if (db != null) db.drop()

  protected def needsMongo(): Unit = assume(db != null, s"no MongoDB at $uri")
}
