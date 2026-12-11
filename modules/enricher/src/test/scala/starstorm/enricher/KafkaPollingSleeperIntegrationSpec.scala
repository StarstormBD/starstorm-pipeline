package starstorm.enricher

import java.time.Duration
import java.util.{Properties, UUID}

import scala.collection.JavaConverters._

import org.apache.kafka.clients.admin.{Admin, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.consumer.{CommitFailedException, ConsumerConfig, ConsumerRecord, KafkaConsumer, OffsetAndMetadata}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringSerializer

/** KafkaPollingSleeper on a real Kafka broker: a GitHub wait longer than `max.poll.interval.ms` must not get the
  * enricher dropped from its consumer group, or the message it is working on could not be committed.
  *
  * Runs only when STARSTORM_TEST_KAFKA is set (e.g. `localhost:9092` with `docker compose up -d kafka`); each test
  * creates its own topic and group, and deletes the topic at the end.
  */
class KafkaPollingSleeperIntegrationSpec extends munit.FunSuite {

  private val bootstrap = sys.env.get("STARSTORM_TEST_KAFKA")

  /** Kafka drops the consumer after 3 s without a poll; each test waits 8 s. */
  private val pollInterval = Duration.ofSeconds(3)
  private val waitFor      = Duration.ofSeconds(8)

  override val munitTimeout = scala.concurrent.duration.Duration(2, "min")

  private def needsKafka(): String = {
    assume(bootstrap.isDefined, "STARSTORM_TEST_KAFKA not set: skipping the real-Kafka tests")
    bootstrap.get
  }

  /** A fresh topic with one message, and the enricher's consumer settings (own group, 3 s poll interval) on it.
    * Returns the consumer once it holds that message, not yet committed.
    */
  private def withConsumerHoldingOneMessage(body: (KafkaConsumer[String, String], ConsumerRecord[String, String]) => Unit): Unit = {
    val servers = needsKafka()
    val topic   = s"starstorm-test-${UUID.randomUUID()}"
    val adminProps = new Properties()
    adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, servers)
    val admin = Admin.create(adminProps)
    try {
      admin.createTopics(Seq(new NewTopic(topic, 1, 1.toShort)).asJava).all().get()

      val producerProps = new Properties()
      producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, servers)
      producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
      producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
      val producer = new KafkaProducer[String, String](producerProps)
      try producer.send(new ProducerRecord(topic, "o/tool", "{}")).get()
      finally producer.close()

      val props = EnrichConsumer.properties(servers)
      props.put(ConsumerConfig.GROUP_ID_CONFIG, s"starstorm-test-${UUID.randomUUID()}")
      props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, pollInterval.toMillis.toString)
      val consumer = new KafkaConsumer[String, String](props)
      try {
        consumer.subscribe(Seq(topic).asJava)
        var record   = Option.empty[ConsumerRecord[String, String]]
        val deadline = System.nanoTime() + 30L * 1000 * 1000 * 1000
        while (record.isEmpty && System.nanoTime() < deadline)
          record = consumer.poll(Duration.ofMillis(500)).asScala.headOption
        assert(record.isDefined, "the test message never arrived")
        body(consumer, record.get)
      } finally consumer.close(Duration.ofSeconds(5))
    } finally {
      admin.deleteTopics(Seq(topic).asJava).all().get()
      admin.close()
    }
  }

  private def commit(consumer: KafkaConsumer[String, String], r: ConsumerRecord[String, String]): Unit =
    consumer.commitSync(Map(new TopicPartition(r.topic, r.partition) -> new OffsetAndMetadata(r.offset + 1)).asJava)

  test("a GitHub wait (8 s) longer than max.poll.interval.ms (3 s): the consumer stays in its group and commits") {
    withConsumerHoldingOneMessage { (consumer, record) =>
      val sleeper = new KafkaPollingSleeper(consumer, () => false)
      sleeper(waitFor)
      assert(sleeper.pollsWhileWaiting >= 5, s"only ${sleeper.pollsWhileWaiting} polls in 8 s")
      commit(consumer, record) // throws CommitFailedException if the consumer was dropped
      val tp = new TopicPartition(record.topic, record.partition)
      assertEquals(consumer.committed(Set(tp).asJava).get(tp).offset, record.offset + 1)
      assert(consumer.paused().isEmpty)
    }
  }

  test("control: the same wait with a plain sleep gets the consumer dropped, and the commit fails") {
    withConsumerHoldingOneMessage { (consumer, record) =>
      Thread.sleep(waitFor.toMillis)
      intercept[CommitFailedException](commit(consumer, record))
    }
  }
}
