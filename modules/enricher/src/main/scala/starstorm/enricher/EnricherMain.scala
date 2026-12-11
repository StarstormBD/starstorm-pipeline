package starstorm.enricher

import java.nio.file.Paths
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

import com.mongodb.{ConnectionString, MongoClientSettings}
import com.mongodb.client.{MongoClient, MongoClients}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.slf4j.LoggerFactory

import starstorm.common.config.{MongoConfig, StarStormConfig}
import starstorm.common.enrich.EnrichedRepos
import starstorm.enricher.embed.MiniLmEmbedder
import starstorm.enricher.github.RestGitHubClient
import starstorm.enricher.lsh.LshConfigStore

/** The enricher (F6, F12): `repos-to-enrich` → GitHub (README, description, topics) → embedding and LSH band
  * keys → `repos`.
  *
  * {{{
  *   scripts/download-model.sh                                the model, once (data/models/, gitignored)
  *   sbt enricher/run                                         from the repo root, against localhost
  *   docker compose --profile pipeline up -d enricher         in Docker
  * }}}
  *
  * At startup, in this order: the `lshBands` index, the `lsh_config` hyperplanes (created once), the
  * "already enriched?" checker rebuilt from `repos` (`enrich.checker`), the model, the GitHub client
  * (`GITHUB_TOKENS`). Then it reads messages until stopped. It runs until stopped (Ctrl+C,
  * `docker compose stop`); a GitHub rate limit or outage only pauses it. Exit code 1 on an error that would hit every
  * message (MongoDB or Kafka down, all tokens refused, model missing); Docker then restarts it
  * (`restart: unless-stopped`) and the message that failed is read again.
  */
object EnricherMain {

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val stopping = new AtomicBoolean(false)
    val ok =
      try { run(stopping); true }
      catch {
        case _: InterruptedException if stopping.get() => true
        case NonFatal(e) if stopping.get() =>
          log.info(s"Stopped while handling a message (${e.getClass.getSimpleName}); it is read again next time")
          true
        case NonFatal(e) =>
          log.error(s"Enricher stopped: ${e.getMessage}", e)
          false
      }
    // During a shutdown the JVM is already exiting; System.exit would wait for the shutdown hook, which waits for us.
    if (!stopping.get()) sys.exit(if (ok) 0 else 1)
  }

  def run(stopping: AtomicBoolean): Unit = {
    val config = StarStormConfig.load()

    // The enricher's one MongoDB client, shared by everything below and closed at the end.
    val mongo = mongoClient(config.mongo)
    try {
      val database = mongo.getDatabase(config.mongo.database)
      val store    = new MongoRepoStore(database)
      store.ensureIndexes()

      val lsh = new LshConfigStore(database).loadOrCreate(config.embed.lshSeed)
      log.info(s"LSH: seed ${lsh.seed}, ${lsh.bands} bands x ${lsh.rowsPerBand} rows, dim ${lsh.dim}")

      val enriched = EnrichedRepos.load(database, config.enrich)
      log.info(s"Already enriched? checker: $enriched")

      val embedder = MiniLmEmbedder.load(Paths.get(config.embed.modelDir))
      try {
        val consumer = new KafkaConsumer[String, String](EnrichConsumer.properties(config.kafka.bootstrapServers))
        try {
          // GitHub waits (rate limit, outage) keep polling Kafka with the partitions paused, so the consumer stays
          // in its group however long they last; they end at once when a stop is requested.
          val sleeper = new KafkaPollingSleeper(consumer, () => stopping.get())
          val github  = new RestGitHubClient(config.github.tokens, sleeper = sleeper)
          log.info(s"GitHub: $github")
          try {
            val processor = new EnrichProcessor(github, new RepoEnricher(embedder, lsh, store), enriched, store)
            val loop      = new EnrichConsumer(consumer, processor.process, () => stopping.get())
            onShutdown(stopping, consumer)
            loop.run()
            log.info(s"Stopped. ${github.callsMade} GitHub call(s) made, ${sleeper.pollsWhileWaiting} poll(s) while waiting for GitHub")
          } finally github.close()
        } finally {
          Thread.interrupted() // a stop interrupts a GitHub wait; clear it so closing is not cut short
          consumer.close(java.time.Duration.ofSeconds(10))
        }
      } finally embedder.close()
    } finally mongo.close()
  }

  /** On Ctrl+C or `docker compose stop`: ask the loop to stop after the current message, wake it if it waits on
    * Kafka, and interrupt it if it waits for GitHub (rate limit or outage). Waits up to 30 s for it to close everything.
    */
  private def onShutdown(stopping: AtomicBoolean, consumer: KafkaConsumer[String, String]): Unit = {
    val worker = Thread.currentThread()
    Runtime.getRuntime.addShutdownHook(new Thread(() => {
      log.info("Stopping the enricher")
      stopping.set(true)
      consumer.wakeup()
      worker.interrupt()
      worker.join(30000)
    }))
  }

  /** A `MongoClient` is thread-safe and keeps its own pool of connections, so one per program is enough. */
  private def mongoClient(config: MongoConfig): MongoClient =
    MongoClients.create(
      MongoClientSettings
        .builder()
        .applyConnectionString(new ConnectionString(config.uri))
        .applyToClusterSettings(b => { b.serverSelectionTimeout(10, TimeUnit.SECONDS); () })
        .build()
    )
}
