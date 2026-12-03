package starstorm.producer

import java.util.Properties
import java.util.concurrent.{ExecutionException, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference

import org.apache.kafka.clients.admin.{Admin, AdminClientConfig}
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory

import starstorm.common.kafka.{Json, Topic, Topics}
import starstorm.common.model.GhEvent

/** Publishes [[GhEvent]]s to the `github-events` topic: key = repo ("owner/name"), value = the contract
  * JSON from `Json.write`. Same key → same partition, so all events of one repo stay in order.
  *
  * Sending is asynchronous: `send` puts the event in a buffer and returns; Kafka's I/O thread sends
  * batches. If Kafka rejects a batch, the error is kept and thrown by the next `send` or `flush`, so the
  * producer stops instead of losing events without anyone noticing (the pipeline is exact, constitution III).
  */
final class KafkaPublisher(bootstrapServers: String, topic: Topic = Topics.GithubEvents) extends AutoCloseable {

  private val producer = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    props.put(ProducerConfig.CLIENT_ID_CONFIG, "starstorm-producer")
    // Wait until the broker has stored each batch; retries can't create duplicates (idempotence).
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
    // Wait up to 20 ms to fill batches of up to 128 KB, compressed with lz4: far fewer requests at 50x.
    props.put(ProducerConfig.LINGER_MS_CONFIG, "20")
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, (128 * 1024).toString)
    props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4")
    new KafkaProducer[String, String](props, new StringSerializer, new StringSerializer)
  }

  // The first error reported by Kafka's I/O thread (null while all is well).
  private val failure = new AtomicReference[Throwable]()

  private val onAck: Callback = (_, error) => if (error != null) failure.compareAndSet(null, error)

  def send(event: GhEvent): Unit = {
    throwIfFailed()
    // No record timestamp is given, so Kafka stamps the send time. On purpose: with the event's own time
    // (March 2025) Kafka's 7-day retention would see the data as old and delete it within minutes.
    // The event time travels in the JSON (`createdAt`), which is what every window uses.
    producer.send(new ProducerRecord[String, String](topic.name, event.repo, Json.write(event)), onAck)
  }

  /** Blocks until every event sent so far is stored by Kafka. */
  def flush(): Unit = {
    producer.flush()
    throwIfFailed()
  }

  /** Sends what is still buffered (waiting up to 10 s) and closes the connection. */
  override def close(): Unit = producer.close(java.time.Duration.ofSeconds(10))

  private def throwIfFailed(): Unit = {
    val error = failure.get()
    if (error != null)
      throw new IllegalStateException(s"Kafka did not accept events for ${topic.name}: ${error.getMessage}", error)
  }
}

object KafkaPublisher {

  private val log = LoggerFactory.getLogger(getClass)

  /** Fails at start with a clear message if Kafka can't be reached or the topic doesn't exist.
    * Topics are never created automatically (KAFKA_AUTO_CREATE_TOPICS_ENABLE=false in docker-compose.yml).
    */
  def checkTopic(bootstrapServers: String, topic: Topic = Topics.GithubEvents): Unit = {
    val props = new Properties()
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000")
    props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000")
    val admin = Admin.create(props)
    try {
      val description = admin
        .describeTopics(java.util.Collections.singleton(topic.name))
        .allTopicNames()
        .get(20, TimeUnit.SECONDS)
        .get(topic.name)
      val partitions = description.partitions().size()
      if (partitions != topic.partitions)
        log.warn(s"Topic ${topic.name} has $partitions partitions, expected ${topic.partitions} (scripts/create-topics.sh)")
      log.info(s"Kafka at $bootstrapServers: topic ${topic.name} has $partitions partitions")
    } catch {
      case e: ExecutionException if e.getCause.isInstanceOf[UnknownTopicOrPartitionException] =>
        throw new IllegalStateException(
          s"Kafka topic ${topic.name} does not exist. Start the stack with `docker compose up -d` " +
            "(its kafka-init service creates the topics) or run scripts/create-topics.sh."
        )
      case e @ (_: TimeoutException | _: ExecutionException) =>
        throw new IllegalStateException(
          s"Cannot reach Kafka at $bootstrapServers (${e.getMessage}). Is it running? `docker compose up -d`",
          e
        )
    } finally admin.close(java.time.Duration.ofSeconds(5))
  }
}
