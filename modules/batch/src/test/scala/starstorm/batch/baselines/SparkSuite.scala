package starstorm.batch.baselines

import java.time.Instant

import org.apache.spark.sql.SparkSession

import starstorm.common.model.{EventType, GhEvent}

/** One local Spark session (UTC, 2 shuffle partitions) shared by the tests of a suite. */
trait SparkSuite extends munit.FunSuite {

  lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName(getClass.getSimpleName)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", 2L)
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()
}

/** Short builders for test events. `at` is "yyyy-MM-ddTHH:mm:ss" in UTC. */
object Ev {
  def at(dateTime: String): Instant = Instant.parse(s"${dateTime}Z")

  def star(id: String, repo: String, actor: String, time: String): GhEvent = GhEvent(id, EventType.Watch, repo, actor, at(time))
  def fork(id: String, repo: String, actor: String, time: String): GhEvent = GhEvent(id, EventType.Fork, repo, actor, at(time))
  def push(id: String, repo: String, actor: String, time: String): GhEvent = GhEvent(id, EventType.Push, repo, actor, at(time))
}
