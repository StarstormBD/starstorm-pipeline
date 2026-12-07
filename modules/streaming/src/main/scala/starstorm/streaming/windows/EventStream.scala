package starstorm.streaming.windows

import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoders, SparkSession}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{col, from_json, udf}

import starstorm.common.kafka.Topics
import starstorm.common.model.GhEvent

/** Reading and cleaning `github-events` (F2, FR-002). Shared by Q1 (window counts) and Q3 (attention),
  * so both drop exactly the same events.
  *
  * {{{
  *   val events = EventStream.clean(EventStream.read(spark, bootstrapServers, maxRecordsPerBatch), watermarkMinutes)
  * }}}
  */
object EventStream {

  /** The `GhEvent` columns, as Spark reads them from the contract JSON. */
  val Schema = Encoders.product[GhEvent].schema

  /** The one bot rule ([[GhEvent.isBot]]) as a Spark function, so Q1, Q2 and Q3 can't drift apart. */
  val isBot: UserDefinedFunction = udf((actor: String) => GhEvent.isBot(actor))

  /** `github-events` as a stream of [[GhEvent]], from the earliest offset when there is no checkpoint yet.
    * Records that aren't valid contract JSON (no id, repo, type, actor or time) are dropped.
    *
    * `maxRecordsPerBatch` (`starstorm.streaming.maxRecordsPerBatch`): without a limit, starting after a full
    * replay is already in Kafka would read all 6M events in one batch and keep every window of the day in
    * state at once. 100k records are about 20 minutes of GitHub time; the watermark moves between batches.
    */
  def read(spark: SparkSession, bootstrapServers: String, maxRecordsPerBatch: Long): Dataset[GhEvent] =
    parse(
      spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrapServers)
        .option("subscribe", Topics.GithubEvents.name)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", maxRecordsPerBatch)
        .load()
    )

  /** Kafka records (a `value` column) to events. Also works on a static DataFrame. */
  def parse(kafkaRecords: DataFrame): Dataset[GhEvent] = {
    import kafkaRecords.sparkSession.implicits._
    kafkaRecords
      .select(from_json(col("value").cast("string"), Schema).as("e"))
      .select("e.*")
      .where(required.reduce(_ && _))
      .as[GhEvent]
  }

  /** FR-002: drops bot accounts, then duplicate event ids. A duplicate is recognised as long as the first
    * copy is within the watermark, which also bounds the state kept for it. The watermark is on the event's
    * own time (`createdAt`): later stateful steps (windows) drop events older than it.
    *
    * On a static Dataset (tests, batch) there is no watermark and every duplicate is dropped.
    */
  def clean(events: Dataset[GhEvent], watermarkMinutes: Int): Dataset[GhEvent] = {
    val humans = events.where(!isBot(col("actor")))
    if (events.isStreaming)
      humans.withWatermark("createdAt", watermarkDelay(watermarkMinutes)).dropDuplicatesWithinWatermark("id")
    else humans.dropDuplicates("id")
  }

  /** "Up to 10 minutes late is counted" (US1 scenario 4) includes exactly 10 minutes. Spark drops an event
    * whose time equals the watermark, so the delay is one millisecond longer than `minutes`.
    */
  def watermarkDelay(minutes: Int): String = s"${minutes * 60000L + 1} milliseconds"

  private def required: Seq[Column] =
    Seq("id", "eventType", "repo", "actor", "createdAt").map(name => col(name).isNotNull)
}
