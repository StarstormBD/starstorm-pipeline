package starstorm.batch.baselines

import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.functions.{col, when}
import org.apache.spark.sql.types.{StringType, StructType, TimestampType}

import starstorm.common.model.{EventType, GhEvent}

/** Reads raw GH Archive hour files (`*.json.gz`, one event per line) with Spark, as [[GhEvent]]s.
  *
  * The batch counterpart of the producer's `Trim`: the same fields with the same meaning, so batch and
  * streaming start from identical events.
  *
  * {{{
  *   GH Archive            GhEvent
  *   id                ->  id
  *   type              ->  eventType
  *   repo.name         ->  repo
  *   actor.login       ->  actor
  *   created_at        ->  createdAt
  *   payload.ref_type  ->  refType       (CreateEvent only)
  *   payload.description -> description  (CreateEvent only; None when null)
  * }}}
  *
  * Lines that aren't JSON, or that miss a required field, are dropped, as `Trim` drops them.
  */
object GhArchive {

  /** Only the fields we use. With an explicit schema Spark skips the rest of each ~3 KB event and never
    * has to infer a schema from the whole day.
    */
  val RawSchema: StructType = new StructType()
    .add("id", StringType)
    .add("type", StringType)
    .add("actor", new StructType().add("login", StringType))
    .add("repo", new StructType().add("name", StringType))
    .add("payload", new StructType().add("ref_type", StringType).add("description", StringType))
    .add("created_at", StringType)

  /** The events of `files` (local paths or any URI Spark reads). Gzip files can't be split, so Spark
    * reads one file per task.
    */
  def read(spark: SparkSession, files: Seq[String]): Dataset[GhEvent] = {
    import spark.implicits._
    val isCreate = col("type") === EventType.Create
    spark.read
      .schema(RawSchema)
      .json(files: _*)
      .select(
        col("id"),
        col("type").as("eventType"),
        col("repo.name").as("repo"),
        col("actor.login").as("actor"),
        col("created_at").cast(TimestampType).as("createdAt"), // "2025-03-10T15:00:00Z"
        when(isCreate, col("payload.ref_type")).as("refType"),
        when(isCreate, col("payload.description")).as("description")
      )
      .where(Seq("id", "eventType", "repo", "actor", "createdAt").map(c => col(c).isNotNull).reduce(_ && _))
      .as[GhEvent]
  }
}
