package starstorm.enricher

import java.time.Instant

import scala.collection.JavaConverters._

import org.apache.kafka.clients.consumer.{ConsumerRecord, MockConsumer, OffsetResetStrategy}
import org.apache.kafka.common.TopicPartition

import starstorm.common.kafka.{Json, Topics}
import starstorm.common.model.{EnrichReason, RepoToEnrich}

/** EnrichConsumer's loop on Kafka's MockConsumer (no broker): order, commits after processing, bad messages. */
class EnrichConsumerSpec extends munit.FunSuite {

  private val tp = new TopicPartition(Topics.ReposToEnrich.name, 0)
  private val at = Instant.parse("2025-03-12T15:10:00Z")

  private def message(repo: String, reason: String = EnrichReason.Attention): String =
    Json.write(RepoToEnrich(repo, reason, None, at))

  /** A MockConsumer that, on its first poll, is given partition 0 holding `values` from offset 0. */
  private def consumerWith(values: String*): MockConsumer[String, String] = {
    val c = new MockConsumer[String, String](OffsetResetStrategy.EARLIEST)
    c.schedulePollTask(() => {
      c.rebalance(Seq(tp).asJava)
      c.updateBeginningOffsets(Map(tp -> java.lang.Long.valueOf(0L)).asJava)
      values.zipWithIndex.foreach { case (v, i) => c.addRecord(new ConsumerRecord(tp.topic, tp.partition, i.toLong, "key", v)) }
    })
    c
  }

  /** munit's `intercept` lets InterruptedException through (it counts it as fatal), so catch it here. */
  private def interrupted(body: => Any): InterruptedException =
    try { body; fail("expected InterruptedException") }
    catch { case e: InterruptedException => Thread.interrupted(); e }

  /** Loop tests stop at the latest 200 s after the suite starts, so a bug fails them instead of hanging the build. */
  private val deadline                 = System.nanoTime() + 200L * 1000 * 1000 * 1000
  private def deadlinePassed(): Boolean = System.nanoTime() > deadline

  private def committed(c: MockConsumer[String, String]): Option[Long] =
    Option(c.committed(Set(tp).asJava).get(tp)).map(_.offset)

  test("processes messages in order, commits each one after it is processed, stops when asked") {
    val c         = consumerWith(message("a/1"), message("b/2"), message("c/3"))
    var seen      = Vector.empty[String]
    var commits   = Vector.empty[Option[Long]]
    val loop = new EnrichConsumer(c, r => { commits :+= committed(c); seen :+= r.repo; Outcome.Fetched }, () => seen.size >= 3)
    loop.run()
    assertEquals(seen, Vector("a/1", "b/2", "c/3"))
    assertEquals(commits, Vector(None, Some(1L), Some(2L))) // each commit comes after its message
    assertEquals(committed(c), Some(3L))
    assertEquals(loop.outcomes(Outcome.Fetched), 3L)
    assertEquals(c.subscription().asScala.toSet, Set(Topics.ReposToEnrich.name))
  }

  test("a bad or empty message is skipped and committed; the next one is processed") {
    val c    = consumerWith("not json", null, """{"repo":"x/y"}""", message("ok/1"))
    var seen = Vector.empty[String]
    val loop = new EnrichConsumer(c, r => { seen :+= r.repo; Outcome.Fetched }, () => seen.nonEmpty)
    loop.run()
    assertEquals(seen, Vector("ok/1"))
    assertEquals(committed(c), Some(4L))
    assertEquals((loop.outcomes(Outcome.Skipped), loop.outcomes(Outcome.Fetched)), (3L, 1L))
  }

  test("process throws (e.g. MongoDB down): the loop stops and that message is not committed") {
    val c = consumerWith(message("a/1"), message("b/2"), message("c/3"))
    val loop = new EnrichConsumer(
      c,
      r => if (r.repo == "b/2") throw new com.mongodb.MongoTimeoutException("down") else Outcome.Fetched,
      () => false
    )
    intercept[com.mongodb.MongoTimeoutException](loop.run())
    assertEquals(committed(c), Some(1L)) // b/2 (offset 1) is read again after the restart
  }

  test("a stop requested mid-batch leaves the rest uncommitted") {
    val c    = consumerWith(message("a/1"), message("b/2"), message("c/3"))
    var seen = 0
    new EnrichConsumer(c, _ => { seen += 1; Outcome.Fetched }, () => seen >= 1).run()
    assertEquals(seen, 1)
    assertEquals(committed(c), Some(1L))
  }

  test("wakeup while waiting on Kafka during a stop ends the loop quietly") {
    val c       = consumerWith()
    var stop    = false
    c.schedulePollTask(() => { stop = true; c.wakeup() })
    new EnrichConsumer(c, _ => Outcome.Fetched, () => stop).run()
    assertEquals(committed(c), None)
  }

  test("consumer settings: manual commits, from the earliest offset, 10 messages per poll, 30 min poll interval") {
    val p = EnrichConsumer.properties("localhost:9092")
    assertEquals(p.getProperty("enable.auto.commit"), "false")
    assertEquals(p.getProperty("auto.offset.reset"), "earliest")
    assertEquals(p.getProperty("group.id"), EnrichConsumer.GroupId)
    assertEquals(p.getProperty("max.poll.records"), "10")
    assertEquals(p.getProperty("max.poll.interval.ms"), (30L * 60 * 1000).toString)
    // A batch without GitHub waits must fit in the interval: 10 messages x (2 calls x 30 s timeout + 60 s spare).
    assert(EnrichConsumer.MaxPollRecords * 2L * 60 * 1000 <= p.getProperty("max.poll.interval.ms").toLong)
  }

  // ---- KafkaPollingSleeper: GitHub waits keep polling with the partitions paused --------------------------

  /** MockConsumer counting its polls. */
  private final class CountingConsumer extends MockConsumer[String, String](OffsetResetStrategy.EARLIEST) {
    @volatile var polls = 0
    override def poll(timeout: java.time.Duration): org.apache.kafka.clients.consumer.ConsumerRecords[String, String] = {
      polls += 1; super.poll(timeout)
    }
  }

  private def counting(values: String*): CountingConsumer = {
    val c = new CountingConsumer
    c.schedulePollTask(() => {
      c.rebalance(Seq(tp).asJava)
      c.updateBeginningOffsets(Map(tp -> java.lang.Long.valueOf(0L)).asJava)
      values.zipWithIndex.foreach { case (v, i) => c.addRecord(new ConsumerRecord(tp.topic, tp.partition, i.toLong, "key", v)) }
    })
    c
  }

  test("a GitHub wait keeps polling (consumer stays alive), reads nothing new, commits nothing; then all messages follow in order") {
    val c       = counting(message("a/1"), message("b/2"))
    val sleeper = new KafkaPollingSleeper(c, () => false, step = java.time.Duration.ofMillis(20))
    var seen    = Vector.empty[String]
    var duringWait = (Option.empty[Long], 0)
    val loop = new EnrichConsumer(
      c,
      r => {
        if (r.repo == "a/1") {
          // a message arriving during the wait: its partition is paused, so it must not be read yet
          c.addRecord(new ConsumerRecord(tp.topic, tp.partition, 2L, "key", message("c/3")))
          val before = c.polls
          sleeper(java.time.Duration.ofMillis(300))
          duringWait = (committed(c), c.polls - before)
        }
        seen :+= r.repo
        Outcome.Fetched
      },
      () => seen.size >= 3 || deadlinePassed()
    )
    loop.run()
    assertEquals(seen, Vector("a/1", "b/2", "c/3"))
    assertEquals(duringWait._1, None) // a/1 not committed while it waited
    assert(duringWait._2 >= 5, s"only ${duringWait._2} polls during a 300 ms wait")
    assertEquals(committed(c), Some(3L))
    assert(c.paused().isEmpty, "partitions resumed after the wait")
    assertEquals(sleeper.pollsWhileWaiting, duringWait._2.toLong)
  }

  test("a rebalance during the wait (new, unpaused partition): its records are not processed, and the consumer is moved back to them") {
    // MockConsumer drops records once it returned them, so it can't show them coming again; real Kafka reads
    // again from the position, which is what this checks (and KafkaPollingSleeperIntegrationSpec on a real broker).
    val tp1     = new TopicPartition(Topics.ReposToEnrich.name, 1)
    val c       = counting(message("a/1"))
    val sleeper = new KafkaPollingSleeper(c, () => false, step = java.time.Duration.ofMillis(20))
    var seen    = Vector.empty[String]
    var after   = (Option.empty[Long], Set.empty[TopicPartition])
    val loop = new EnrichConsumer(
      c,
      r => {
        c.schedulePollTask(() => { // runs inside a poll of the wait, after the sleeper paused what it had
          c.rebalance(Seq(tp, tp1).asJava)
          c.updateBeginningOffsets(Map(tp1 -> java.lang.Long.valueOf(0L)).asJava)
          c.seek(tp, 1L)
          c.addRecord(new ConsumerRecord(tp1.topic, tp1.partition, 0L, "key", message("x/1")))
          c.addRecord(new ConsumerRecord(tp1.topic, tp1.partition, 1L, "key", message("x/2")))
        })
        sleeper(java.time.Duration.ofMillis(200))
        after = (Some(c.position(tp1)), c.paused().asScala.toSet)
        seen :+= r.repo
        Outcome.Fetched
      },
      () => seen.nonEmpty || deadlinePassed()
    )
    loop.run()
    assertEquals(seen, Vector("a/1"))         // x/1 and x/2 were returned by a poll of the wait, but not processed
    assertEquals(after._1, Some(0L))          // ... and the consumer is back at x/1, so they are read again
    assertEquals(after._2, Set.empty[TopicPartition])
    assertEquals(Option(c.committed(Set(tp1).asJava).get(tp1)), None)
  }

  test("a stop requested during a GitHub wait ends it at once with InterruptedException; nothing committed") {
    val c       = counting(message("a/1"))
    var stop    = false
    val sleeper = new KafkaPollingSleeper(c, () => stop, step = java.time.Duration.ofMillis(20))
    val loop = new EnrichConsumer(c, _ => { stop = true; sleeper(java.time.Duration.ofHours(1)); Outcome.Fetched }, () => false)
    val started = System.nanoTime()
    interrupted(loop.run())
    assert((System.nanoTime() - started) / 1000000 < 5000, "the 1-hour wait ended at once")
    assertEquals(committed(c), None)
    assert(c.paused().isEmpty)
  }

  test("a wakeup during a GitHub wait (shutdown hook) becomes InterruptedException; nothing committed") {
    val c       = counting(message("a/1"))
    val sleeper = new KafkaPollingSleeper(c, () => false, step = java.time.Duration.ofMillis(20))
    val loop    = new EnrichConsumer(c, _ => { c.wakeup(); sleeper(java.time.Duration.ofHours(1)); Outcome.Fetched }, () => false)
    interrupted(loop.run())
    assertEquals(committed(c), None)
  }
}
