package starstorm.streaming.windows

import java.nio.file.{Files, Path}
import java.time.Instant

import org.apache.spark.sql.SparkSession

import starstorm.common.model.{EventType, GhEvent, RefType}

/** One local Spark session (UTC, 2 state partitions) shared by the tests of a suite. */
trait SparkSuite extends munit.FunSuite {

  // Streaming tests run several micro-batches and a restart: 31–44 s on a Windows laptop, over munit's 30 s.
  override val munitTimeout: scala.concurrent.duration.Duration = scala.concurrent.duration.Duration(3, "min")

  lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName(getClass.getSimpleName)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", 2L)
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  def tempDir(prefix: String): Path = Files.createTempDirectory(prefix)
}

/** Short builders for test events. Times are "HH:MM:SS" on 12 March 2025. */
object Ev {
  def at(hms: String): Instant = Instant.parse(s"2025-03-12T${hms}Z")

  def star(id: String, repo: String, actor: String, hms: String): GhEvent  = GhEvent(id, EventType.Watch, repo, actor, at(hms))
  def fork(id: String, repo: String, actor: String, hms: String): GhEvent  = GhEvent(id, EventType.Fork, repo, actor, at(hms))
  def push(id: String, repo: String, actor: String, hms: String): GhEvent  = GhEvent(id, EventType.Push, repo, actor, at(hms))

  def create(id: String, repo: String, hms: String, refType: String = RefType.Repository, description: Option[String] = None): GhEvent =
    GhEvent(id, EventType.Create, repo, "creator", at(hms), Some(refType), description)
}
