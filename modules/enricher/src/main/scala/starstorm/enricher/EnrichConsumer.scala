package starstorm.enricher

import java.time.{Clock, Duration, Instant}
import java.util.Properties

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.kafka.clients.consumer.{Consumer, ConsumerConfig, ConsumerRebalanceListener, OffsetAndMetadata}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.{InterruptException, WakeupException}
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory

import starstorm.common.kafka.{Json, Topics}
import starstorm.common.model.RepoToEnrich

/** Reads `repos-to-enrich` and hands each message to `process`, one at a time, in order.
  *
  * At-least-once: a message's offset is committed only after it was processed, so a crash or a stop reads it
  * again after the restart. Processing twice is harmless (the repo is then already enriched, or the same
  * description is stored again). A message that is not a valid `RepoToEnrich` is logged and skipped.
  * If `process` throws, the loop stops with that exception and the message is not committed.
  *
  * @param process usually [[EnrichProcessor.process]]
  * @param stopRequested checked before each message; true ends the loop (the rest is read again next time)
  */
final class EnrichConsumer(
    consumer: Consumer[String, String],
    process: RepoToEnrich => Outcome,
    stopRequested: () => Boolean,
    clock: Clock = Clock.systemUTC(),
    summaryEvery: Duration = Duration.ofMinutes(1)
) {
  private val log = LoggerFactory.getLogger(getClass)

  private val counts                    = mutable.LinkedHashMap(Outcome.All.map(_ -> 0L): _*)
  private var lastSummary: Instant      = clock.instant()
  private var sinceSummary              = 0L

  /** Messages handled so far, by outcome. */
  def outcomes: Map[Outcome, Long] = counts.toMap

  /** Polls and processes until a stop is requested or the consumer is woken up (`consumer.wakeup()`). */
  def run(): Unit = {
    consumer.subscribe(
      Seq(Topics.ReposToEnrich.name).asJava,
      new ConsumerRebalanceListener {
        def onPartitionsAssigned(ps: java.util.Collection[TopicPartition]): Unit =
          log.info(s"Reading ${ps.asScala.map(_.toString).toSeq.sorted.mkString(", ")}")
        def onPartitionsRevoked(ps: java.util.Collection[TopicPartition]): Unit = ()
      }
    )
    try {
      while (!stopRequested()) {
        val records = consumer.poll(Duration.ofSeconds(1)).iterator().asScala
        while (records.hasNext && !stopRequested()) {
          val r = records.next()
          val outcome = Option(r.value).map(Json.read[RepoToEnrich]) match {
            case Some(Right(request)) => process(request)
            case Some(Left(e)) =>
              log.warn(s"Skipped a message that is not a RepoToEnrich (${r.topic}-${r.partition} offset ${r.offset}): ${e.getMessage}")
              Outcome.Skipped
            case None =>
              log.warn(s"Skipped an empty message (${r.topic}-${r.partition} offset ${r.offset})")
              Outcome.Skipped
          }
          consumer.commitSync(Map(new TopicPartition(r.topic, r.partition) -> new OffsetAndMetadata(r.offset + 1)).asJava)
          counts(outcome) += 1
          sinceSummary += 1
        }
        logSummaryIfDue()
      }
    } catch {
      case _: WakeupException if stopRequested() => () // asked to stop while waiting in poll
    }
    logSummary()
  }

  private def logSummaryIfDue(): Unit =
    if (sinceSummary > 0 && !clock.instant().isBefore(lastSummary.plus(summaryEvery))) logSummary()

  private def logSummary(): Unit = {
    log.info(s"$sinceSummary message(s) since the last summary; in total: ${counts.map { case (o, n) => s"${o.name} $n" }.mkString(", ")}")
    sinceSummary = 0
    lastSummary = clock.instant()
  }
}

object EnrichConsumer {

  /** The enricher's consumer group: offsets are kept per group, so a restart goes on where it stopped. */
  val GroupId = "starstorm-enricher"

  /** Most messages taken per poll. Kafka expects the next poll within `max.poll.interval.ms`; 10 keeps a batch
    * short even at the anonymous 60 calls per hour (about 30 repos), and GitHub waits poll on their own
    * ([[KafkaPollingSleeper]]).
    */
  val MaxPollRecords = 10

  /** Kafka drops a consumer that doesn't poll for this long. Waits for GitHub (rate limit, outage) keep polling
    * ([[KafkaPollingSleeper]]), so this only has to cover 10 messages without waits: each at most 2 HTTP calls
    * with a 30 s timeout, plus the embedding and the MongoDB write.
    */
  val MaxPollInterval: java.time.Duration = java.time.Duration.ofMinutes(30)

  /** Settings of the enricher's Kafka consumer. */
  def properties(bootstrapServers: String): Properties = {
    val p = new Properties()
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    p.put(ConsumerConfig.GROUP_ID_CONFIG, GroupId)
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "enricher")
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, MaxPollRecords.toString)
    p.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, MaxPollInterval.toMillis.toString)
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    p
  }
}

/** The waits of the GitHub client (rate limit, outage) for the enricher: instead of sleeping, it keeps polling Kafka
  * with every assigned partition paused, so Kafka sees the consumer alive however long GitHub takes, and no new
  * message is read meanwhile. A rebalance during the wait may hand over a partition that is not paused yet; records
  * it returns are not processed: the consumer is moved back to them, so they come again after the wait.
  *
  * Must run on the consumer's thread (the GitHub client is called from the processing loop, so it does).
  * Throws InterruptedException when a stop is requested, the thread is interrupted, or the consumer is woken up,
  * so the message being processed is not committed and is read again after the restart.
  *
  * @param step longest single poll; the stop request is checked at least this often
  */
final class KafkaPollingSleeper(
    consumer: Consumer[String, String],
    stopRequested: () => Boolean,
    clock: Clock = Clock.systemUTC(),
    step: Duration = Duration.ofSeconds(1)
) extends (Duration => Unit) {

  private var polls = 0L

  /** Polls made while waiting, so far. */
  def pollsWhileWaiting: Long = polls

  override def apply(wait: Duration): Unit = {
    val until = clock.instant().plus(wait)
    try {
      var left = Duration.between(clock.instant(), until)
      while (!left.isNegative && !left.isZero) {
        if (stopRequested() || Thread.currentThread().isInterrupted) throw new InterruptedException("enricher stopping")
        consumer.pause(consumer.assignment()) // again each time: a rebalance may have added partitions
        val records = consumer.poll(if (left.compareTo(step) < 0) left else step)
        polls += 1
        records.partitions().asScala.foreach { tp =>
          consumer.seek(tp, records.records(tp).get(0).offset) // read them again after the wait
        }
        left = Duration.between(clock.instant(), until)
      }
    } catch {
      case _: WakeupException   => throw new InterruptedException("enricher stopping (consumer woken up)")
      case _: InterruptException => throw new InterruptedException("enricher stopping (interrupted while polling)")
    } finally consumer.resume(consumer.assignment())
  }
}
