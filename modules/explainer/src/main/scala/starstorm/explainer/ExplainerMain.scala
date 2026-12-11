package starstorm.explainer

import java.time.{Clock, Duration}
import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.MongoClients
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory

import starstorm.common.config.StarStormConfig
import starstorm.common.kafka.{Json, Topics}
import starstorm.common.model.{AlertChange, AlertChangeKind}
import starstorm.explainer.llm.LlmClient

/** The LLM explainer (F10, ERD R10): `trend-alerts` → README or description from `repos` → LLM → `category`,
  * `reason` and `explainedAt` in `alerts`.
  *
  * {{{
  *   sbt explainer/run                                        from the repo root, against localhost
  *   docker compose --profile pipeline up -d explainer        in Docker
  * }}}
  *
  * `.env`: `STARSTORM_LLM_PROVIDER=groq`, `STARSTORM_LLM_MODEL=<a Groq model>` and `GROQ_API_KEY`. With the default
  * `noop` it runs but calls nothing, and alerts stay without a reason (FR-012).
  *
  * At startup every alert without an explanation is put on the list ([[Explainer]]); then each alert Q2 opens is
  * added from `trend-alerts`, and `alerts` is checked again every [[ExplainerMain.RefreshEvery]]. Offsets are committed
  * as soon as an alert is on the list: after a restart the list is rebuilt from `alerts`, so nothing is lost.
  * Stops on Ctrl+C or `docker compose stop`; exits with code 1 if MongoDB or Kafka fail, and Docker restarts it.
  */
object ExplainerMain {

  private val log = LoggerFactory.getLogger(getClass)

  /** The explainer's consumer group, so a restart goes on where it stopped. */
  val GroupId = "starstorm-explainer"

  /** How often `alerts` is scanned for alerts without an explanation that are not on the list. */
  val RefreshEvery: Duration = Duration.ofMinutes(5)

  def main(args: Array[String]): Unit = {
    val stopping = new AtomicBoolean(false)
    val ok =
      try { run(stopping); true }
      catch {
        case NonFatal(_) if stopping.get() => true
        case NonFatal(e) =>
          log.error(s"Explainer stopped: ${e.getMessage}", e)
          false
      }
    if (!stopping.get()) sys.exit(if (ok) 0 else 1)
  }

  def run(stopping: AtomicBoolean): Unit = {
    val config = StarStormConfig.load()
    val llm    = LlmClient.fromConfig(config.llm)
    val mongo = MongoClients.create(
      MongoClientSettings
        .builder()
        .applyConnectionString(new ConnectionString(config.mongo.uri))
        .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
        .build()
    )
    try {
      val database  = mongo.getDatabase(config.mongo.database)
      val explainer = new Explainer(llm, new MongoAlertStore(database), new MongoRepoTexts(database))
      val consumer  = new KafkaConsumer[String, String](properties(config.kafka.bootstrapServers))
      try {
        log.info(s"LLM: $llm${if (llm.enabled) "" else " (alerts stay without a reason)"}; ${explainer.refresh()} alert(s) without an explanation")
        onShutdown(stopping, consumer)
        consumer.subscribe(Seq(Topics.TrendAlerts.name).asJava)
        val clock       = Clock.systemUTC()
        var lastRefresh = clock.instant()
        var lastSummary = clock.instant()
        try {
          while (!stopping.get()) {
            val records = consumer.poll(Duration.ofSeconds(1)).asScala
            records.foreach { r =>
              Option(r.value).map(Json.read[AlertChange]) match {
                case Some(Right(c)) if c.change == AlertChangeKind.Opened => explainer.add(PendingAlert(c.alertId, c.repo))
                case Some(Right(_))                                       => ()
                case _ => log.warn(s"Skipped a message that is not an AlertChange (${r.topic}-${r.partition} offset ${r.offset})")
              }
            }
            if (records.nonEmpty) consumer.commitSync()
            explainer.step()
            val now = clock.instant()
            if (!now.isBefore(lastRefresh.plus(RefreshEvery))) { explainer.refresh(); lastRefresh = now }
            if (!now.isBefore(lastSummary.plus(Duration.ofMinutes(1)))) { summary(explainer); lastSummary = now }
          }
        } catch { case _: WakeupException if stopping.get() => () }
        summary(explainer)
      } finally {
        consumer.close(java.time.Duration.ofSeconds(10))
        llm.close()
      }
    } finally mongo.close()
  }

  private def summary(explainer: Explainer): Unit =
    log.info(s"${explainer.pending.size} alert(s) waiting; ${explainer.totals.map { case (k, v) => s"$k $v" }.mkString(", ")}")

  def properties(bootstrapServers: String): Properties = {
    val p = new Properties()
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers)
    p.put(ConsumerConfig.GROUP_ID_CONFIG, GroupId)
    p.put(ConsumerConfig.CLIENT_ID_CONFIG, "explainer")
    p.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false")
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
    p
  }

  /** On Ctrl+C or `docker compose stop`: stop after the current step and wake the consumer if it waits on Kafka. */
  private def onShutdown(stopping: AtomicBoolean, consumer: KafkaConsumer[String, String]): Unit = {
    val worker = Thread.currentThread()
    Runtime.getRuntime.addShutdownHook(new Thread(() => {
      log.info("Stopping the explainer")
      stopping.set(true)
      consumer.wakeup()
      worker.join(30000)
    }))
  }
}
