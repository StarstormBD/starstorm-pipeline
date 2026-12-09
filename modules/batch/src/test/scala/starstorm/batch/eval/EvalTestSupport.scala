package starstorm.batch.eval

import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.TimeUnit

import scala.util.Try

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients, MongoDatabase}
import org.bson.Document

import starstorm.common.config.{ConfigLoader, StarStormConfig}
import starstorm.common.model.{Cost, EvalRunDoc, Structure}
import starstorm.common.mongo.Ids

/** The repo's conf/application.conf, found from the working directory (sbt runs tests in modules/batch). */
object TestConfig {
  lazy val config: StarStormConfig = {
    val start = Paths.get("").toAbsolutePath
    val file = Iterator
      .iterate(start)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve("conf/application.conf"))
      .find(p => Files.isRegularFile(p))
      .getOrElse(throw new IllegalStateException(s"conf/application.conf not found above $start"))
    ConfigLoader.load(file.toString)
  }
}

/** A fake experiment with known numbers. Exact answer 100, memory 1,000 B; the approximate answer at
  * setting `x` is 100 + x, with memory 10·x B, so its relative error is x / 100.
  */
class FakeExperiment(
    val structure: String = Structure.Hll,
    val settings: Seq[Map[String, Double]] = Seq(Map("x" -> 1.0), Map("x" -> 2.0), Map("x" -> 4.0)),
    failApproxAt: Option[Double] = None,
    failExact: Boolean = false,
    approxMemory: Long = -1
) extends Experiment {
  type Answer = Long

  var exactCalls, approxCalls, memoryReads = 0

  def exact(ctx: EvalContext): Measured[Long] = {
    exactCalls += 1
    if (failExact) throw new IllegalStateException("exact side broke")
    Measured(100L, { memoryReads += 1; 1000L })
  }

  def approx(ctx: EvalContext, params: Map[String, Double]): Measured[Long] = {
    approxCalls += 1
    val x = params("x")
    if (failApproxAt.contains(x)) throw new IllegalStateException(s"approx broke at x=$x")
    Measured(100L + x.toLong, { memoryReads += 1; if (approxMemory >= 0) approxMemory else 10L * x.toLong })
  }

  def score(approx: Long, exact: Long): Score = Score(Errors.relativeError(approx.toDouble, exact.toDouble))
}

object EvalDocs {

  /** An `eval_runs` document with the given numbers. */
  def doc(
      structure: String,
      params: Map[String, Double],
      error: Double,
      approxBytes: Long,
      exactBytes: Long = 2000000L,
      metric: String = "",
      extra: Map[String, Double] = Map.empty,
      dataset: String = "2025-03-12"
  ): EvalRunDoc =
    EvalRunDoc(
      _id = Ids.evalRun(structure, dataset, params),
      structure = structure,
      params = params,
      metric = if (metric.isEmpty) Experiment.metricOf(structure) else metric,
      error = error,
      extraMetrics = extra,
      approx = Cost(approxBytes, 120),
      exact = Cost(exactBytes, 950),
      dataset = dataset,
      runAt = Instant.parse("2026-12-08T14:02:11.123Z")
    )
}

/** For tests that need a real MongoDB (the enricher's MongoTestSupport, for this module). Uses
  * `STARSTORM_TEST_MONGO_URI` (default mongodb://localhost:27017) and a fresh database
  * `starstorm_test_<random>`, dropped afterwards. With no MongoDB, tests calling `needsMongo()` are skipped.
  */
trait MongoTestSupport extends munit.FunSuite {

  private val uri = sys.env.getOrElse("STARSTORM_TEST_MONGO_URI", "mongodb://localhost:27017")

  protected var client: MongoClient = _
  protected var db: MongoDatabase   = _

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

  override def beforeEach(context: BeforeEach): Unit = if (db != null) db.drop()

  protected def needsMongo(): Unit = assume(db != null, s"no MongoDB at $uri")
}

object TempDir {
  def apply(): Path = Files.createTempDirectory("starstorm-eval-")
}
